"""Haplugin协调器模块。"""
import asyncio
import json
import logging
import datetime
import time
import aiohttp
from typing import List, Optional
import paho.mqtt.client as mqtt

from homeassistant.core import HomeAssistant, callback, State
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed
from homeassistant.helpers.dispatcher import async_dispatcher_send
from homeassistant.const import (
    EVENT_STATE_CHANGED,
    EVENT_HOMEASSISTANT_STOP,
)

from .const import *

_LOGGER = logging.getLogger(__name__)
_REPORTING_VIP_TYPES = frozenset({"plus", "pro", "private", "enterprise"})

def _serialize_for_json(obj):
    """将对象转换为 JSON 可序列化的格式，处理 datetime 等特殊类型。"""
    if isinstance(obj, dict):
        return {k: _serialize_for_json(v) for k, v in obj.items()}
    elif isinstance(obj, list):
        return [_serialize_for_json(item) for item in obj]
    elif isinstance(obj, datetime.datetime):
        return obj.isoformat()
    elif isinstance(obj, datetime.date):
        return obj.isoformat()
    elif isinstance(obj, datetime.time):
        return obj.isoformat()
    elif hasattr(obj, '__dict__'):
        # 尝试转换自定义对象
        try:
            return str(obj)
        except Exception:
            return None
    else:
        return obj

class MqttSyncCoordinator(DataUpdateCoordinator):
    """Haplugin协调器，管理MQTT连接和实体状态。"""

    def __init__(
        self, 
        hass: HomeAssistant,
        mqtt_url: str,
        mqtt_port: int,
        username: str,
        password: str,
        web_url: str,
        entities: List[str]
    ):
        """初始化Haplugin协调器。"""
        super().__init__(
            hass,
            _LOGGER,
            name=DOMAIN,
            update_interval=None,  # 我们不需要周期性更新
        )
        self.hass = hass
        self.mqtt_url = mqtt_url
        # 确保端口是整数
        self.mqtt_port = int(mqtt_port) if mqtt_port else 1883
        self.username = username  # 用于MQTT连接和API调用的用户名
        self.password = password  # 用于MQTT连接和API调用的密码
        self.web_url = web_url    # Web服务器URL，用于API调用
        self.entities = entities  # 用于监听和同步的实体列表
        self.client_id = f"ha-xiaodu-{self.username}"
        self._connected = False
        self._last_publish = None
        self._unsub_state_listener = None
        self._unsub_stop_listener = None
        self._reconnect_task = None
        self._reconnect_attempt = 0
        self._mqtt_client = None  # 直接使用Paho MQTT客户端
        self._shutting_down = False
        self._connect_task = None
        self._manual_disconnect = False  # 是否是手动断开连接
        
        # VIP相关信息
        self._vip_type = None
        self._vip_expire_time = None
        
        # 创建消息队列和处理任务
        self._message_queue = asyncio.Queue(maxsize=MAX_QUEUE_SIZE)
        self._queue_processor_task = None
        self._processing = False
        self._messages_processed = 0
        self._messages_failed = 0
        
        # MQTT推送防抖相关
        self._startup_grace_period = 30  # 启动后30秒内不推送MQTT
        self._startup_time = None  # 启动时间
        self._pending_mqtt_publishes = {}  # 待推送的实体状态 {entity_id: state_data}
        self._debounce_timers = {}  # 防抖定时器 {entity_id: task}
        self._mqtt_debounce_delay = 0.5  # 防抖延迟(秒)
    
    async def _async_update_data(self):
        """获取最新数据。"""
        # 格式化VIP到期时间为人类可读格式
        vip_expire_time_human = None
        if self._vip_expire_time:
            try:
                from datetime import datetime
                timestamp = int(self._vip_expire_time)
                dt = datetime.fromtimestamp(timestamp)
                vip_expire_time_human = dt.strftime("%Y-%m-%d %H:%M:%S")
            except Exception as e:
                _LOGGER.error("格式化VIP到期时间失败: %s", str(e))
        
        return {
            "connected": self._connected,
            "last_publish": self._last_publish,
            "entities_count": len(self.entities),
            "entities": self.entities,
            "messages_processed": self._messages_processed,
            "messages_failed": self._messages_failed,
            "queue_size": self._message_queue.qsize() if self._message_queue else 0,
            "vip_type": self._vip_type,
            "vip_expire_time": self._vip_expire_time,
            "vip_expire_time_human": vip_expire_time_human,
        }
    
    async def async_config_entry_first_refresh(self) -> None:
        """首次加载配置时执行初始刷新。"""
        # 设置状态变化监听器
        self._unsub_state_listener = self.hass.bus.async_listen(
            EVENT_STATE_CHANGED, self._state_changed_listener
        )
        
        # 设置停止监听器
        self._unsub_stop_listener = self.hass.bus.async_listen_once(
            EVENT_HOMEASSISTANT_STOP, self.async_shutdown
        )
        
        # 连接MQTT - 使用非阻塞方式
        self._shutting_down = False
        self._connect_task = self.hass.async_create_task(self.async_connect())
        
        
        # 调用父类方法更新数据
        await super().async_config_entry_first_refresh()
    
    def _start_queue_processor(self):
        """启动队列处理任务，但不阻塞。"""
        if self._queue_processor_task is None or self._queue_processor_task.done():
            self._processing = True

            self._queue_processor_task = self.hass.async_create_task(self._process_queue())
    
    async def _process_queue(self):
        """处理消息队列，发送HTTP请求。"""
        try:
            while self._processing:
                try:
                    # 获取队列中的消息（等待直到有消息）
                    message = await self._message_queue.get()
                    
                    try:
                        if self._processing and self._state_reporting_enabled():
                            api_url = f"{self.web_url.rstrip('/')}{CONST_POST_CHANGE_STATE_URL}"
                            await self._post_data(api_url, message)
                    finally:
                        self._message_queue.task_done()

                except asyncio.CancelledError:
                    break
                except Exception as e:
                    _LOGGER.error("处理消息队列时出错: %s", str(e))
                    # 短暂延迟避免CPU使用率过高
                await asyncio.sleep(0.01)
        finally:
            self._processing = False
            _LOGGER.info("队列处理任务已停止")
    
    async def async_connect(self):
        """连接到MQTT服务器。"""
        if self._shutting_down:
            return False
        _LOGGER.info("正在连接到MQTT服务器 %s:%s (尝试 %s)", 
                    self.mqtt_url, self.mqtt_port, self._reconnect_attempt + 1)
        
        # 重置手动断开标志
        self._manual_disconnect = False
        
        # 创建全新的MQTT客户端实例，避免复用旧实例
        if self._mqtt_client:
            old_client = self._mqtt_client
            self._connected = False
            self._discard_pending_state_reports()
            self._mqtt_client = None
            try:
                await self.hass.async_add_executor_job(self._stop_client, old_client)
            except Exception:
                pass
            
        # 创建一个新的客户端ID，避免会话冲突
        self.client_id = f"ha-mqtt-sync-{id(self)}-{datetime.datetime.now().timestamp()}"
        self._mqtt_client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=self.client_id,
            clean_session=True,  # 使用干净会话，避免旧会话问题
            protocol=mqtt.MQTTv311  # 使用MQTT v3.1.1协议
        )
            
        # 设置用户名和密码（如果提供有效值）
        if self.username and self.username.strip() != "" and self.password:
            self._mqtt_client.username_pw_set(self.username, self.password)
            
        # 设置回调
        self._mqtt_client.on_connect = self._on_connect
        self._mqtt_client.on_disconnect = self._on_disconnect
        self._mqtt_client.on_message = self._on_message
        
        # 设置保活间隔，减少断开连接的检测时间
        self._mqtt_client.keepalive = 30
        
        # 优化重连行为
        self._mqtt_client.reconnect_delay_set(min_delay=1, max_delay=120)
        
        # 添加遗嘱消息，当客户端意外断开时通知其他客户端
        self._mqtt_client.will_set(
            topic=f"{MQTT_COMMAND_TOPIC}/{self.username}/status",
            payload=json.dumps({"status": "disconnected"}),
            qos=1,
            retain=True
        )
        
        try:
            # 在事件循环中执行连接
            await self.hass.async_add_executor_job(
                self._connect_mqtt
            )
            return True
        except Exception as e:
            _LOGGER.error("MQTT连接错误: %s", str(e))
            # 在后台处理连接失败，不阻塞启动流程
            self.hass.async_create_task(self._handle_connection_failure())
            return False
    
    def _connect_mqtt(self):
        """在执行器中连接MQTT客户端。"""
        try:
            # 确保端口是整数类型
            port = int(self.mqtt_port)
            # 设置较短的连接超时，避免启动卡顿
            self._mqtt_client.connect(
                self.mqtt_url, 
                port, 
                keepalive=30
            )
            self._mqtt_client.loop_start()  # 启动后台线程
        except Exception as e:
            _LOGGER.error("MQTT连接失败: %s", str(e))
            raise
    
    def _on_connect(self, client, userdata, flags, rc, properties=None):
        """MQTT连接成功回调。"""
        if rc == 0:
            _LOGGER.info("已连接到MQTT服务器 %s:%s (返回码: %s, 已清除会话: %s)", 
                        self.mqtt_url, self.mqtt_port, rc, 
                        getattr(flags, "session_present", False))
            
            # 订阅命令主题
            self._mqtt_client.subscribe(f'{MQTT_COMMAND_TOPIC}/{self.username}')
            
            # 发布测试消息
            self._mqtt_client.publish(
                "testtopic/info", 
                f"Connected: client_id={self.client_id}", 
                qos=1,  # 使用QoS 1确保消息至少送达一次
                retain=False
            )
            
            # 发布连接状态消息，清除遗嘱消息
            self._mqtt_client.publish(
                topic=f"{MQTT_COMMAND_TOPIC}/{self.username}/status",
                payload=json.dumps({"status": "connected", "client_id": self.client_id}),
                qos=1,
                retain=True
            )
            
            # 重置重连尝试计数
            self._reconnect_attempt = 0
            
            # 在主线程中执行连接成功处理
            asyncio.run_coroutine_threadsafe(
                self._handle_connection_success(), 
                self.hass.loop
            )
        else:
            _LOGGER.error("无法连接到MQTT服务器，返回码: %s", rc)
            # 在主线程中执行连接失败处理
            asyncio.run_coroutine_threadsafe(
                self._handle_connection_failure(), 
                self.hass.loop
            )
    
    def _on_disconnect(self, client, userdata, flags, rc, properties=None):
        """MQTT断开连接回调。"""
        if client is not self._mqtt_client:
            return
        # Paho 可能在回调返回后才更新连接状态，先阻止 HA 继续提交状态。
        self._connected = False
        if self._manual_disconnect and rc == 0:
            # 正常手动断开连接
            _LOGGER.info("已手动断开与MQTT服务器的连接")
            return
            
        # 其他所有情况都视为非预期断开
        _LOGGER.warning("从MQTT服务器断开连接，返回码: %s (是否手动断开: %s)", 
                        rc, self._manual_disconnect)
        
        # 确保断开后停止loop，防止资源泄漏
        try:
            client.loop_stop()
        except Exception:
            pass
        
        # 在主线程中执行连接失败处理
        asyncio.run_coroutine_threadsafe(
            self._handle_connection_failure(), 
            self.hass.loop
        )
    
    def _on_message(self, client, userdata, msg):
        """处理收到的MQTT消息。"""
        try:
            topic = msg.topic
            payload_str = msg.payload.decode('utf-8')
            
            _LOGGER.debug("收到MQTT消息: 主题=%s, 内容=%s", topic, payload_str)
            
            # 验证消息是否为有效的JSON
            try:
                payload_json = json.loads(payload_str)
                
                # 验证payload是对象而不是数组或原始类型
                if not isinstance(payload_json, dict):
                    _LOGGER.warning("收到的消息不是JSON对象，已丢弃: %s", payload_str)
                    return
                
                if topic != f"{MQTT_COMMAND_TOPIC}/{self.username}":
                    return

                cmd_type = payload_json.get('type')
                if cmd_type == 'initinfo':
                    asyncio.run_coroutine_threadsafe(
                        self._process_initinfo_message(client, payload_json),
                        self.hass.loop
                    )
                elif cmd_type == 'syncentity':
                    asyncio.run_coroutine_threadsafe(
                        self._sync_device_entities_async(self.entities),
                        self.hass.loop
                    )
                elif cmd_type == 'callservice':
                    asyncio.run_coroutine_threadsafe(
                        self._call_service_async(payload_json),
                        self.hass.loop
                    )
            except json.JSONDecodeError:
                _LOGGER.warning("收到的消息不是有效的JSON，已丢弃: %s", payload_str)
                return
                
        except Exception as e:
            _LOGGER.error("处理MQTT消息时出错: %s", str(e))
    
    @callback
    def _add_to_queue(self, state: State):
        """接收状态变化，使用防抖后同时推送到云端和小程序。"""
        try:
            if isinstance(state, State):
                # 序列化状态数据
                state_data = _serialize_for_json(state.as_dict())
                entity_id = state_data.get('entity_id', 'unknown')
                
                # 存储最新状态（用于防抖后推送）
                self._pending_mqtt_publishes[entity_id] = state_data
                
                # 取消该实体的旧定时器（如果存在）
                if entity_id in self._debounce_timers:
                    old_timer = self._debounce_timers[entity_id]
                    if not old_timer.done():
                        old_timer.cancel()
                
                # 启动新的防抖定时器
                self._debounce_timers[entity_id] = self.hass.async_create_task(
                    self._debounced_state_publish(entity_id)
                )
                _LOGGER.debug("防抖：为 %s 设置 %.1f 秒延迟推送", entity_id, self._mqtt_debounce_delay)
            
        except Exception as e:
            _LOGGER.error("设置状态防抖推送时出错: %s", str(e))
    
    async def _debounced_state_publish(self, entity_id: str):
        """防抖延迟后同时执行POST和MQTT推送。"""
        try:
            # 等待防抖延迟
            await asyncio.sleep(self._mqtt_debounce_delay)
            state_data = self._pending_mqtt_publishes.pop(entity_id, None)
            self._debounce_timers.pop(entity_id, None)
            if not state_data or not self._state_reporting_enabled():
                return

            if self._startup_time:
                elapsed = time.time() - self._startup_time
                if elapsed < self._startup_grace_period:
                    _LOGGER.debug("启动缓冲期内，跳过推送 (已过 %.1f 秒)", elapsed)
                    return

            # 1. POST 到云端
            post_device_data = {
                'type': 'state_changed',
                'data': state_data,
                'openid': self.username,
                'secret': self.password
            }
            
            # 如果队列已满，则移除最旧的消息
            if self._message_queue.full():
                try:
                    self._message_queue.get_nowait()
                    self._message_queue.task_done()
                    _LOGGER.warning("队列已满，丢弃最旧的消息")
                except asyncio.QueueEmpty:
                    pass
            
            self._message_queue.put_nowait(post_device_data)
            _LOGGER.debug("防抖后加入HTTP队列: %s", entity_id)
            
            # 确保队列处理器在运行
            if not self._processing:
                self._start_queue_processor()
            
            # 2. MQTT 推送到小程序
            if self._state_reporting_enabled():
                mqtt_message = {
                    'type': 'state_changed',
                    'data': state_data
                }
                
                topic = f"{MQTT_REPORT_TOPIC}/{self.username}"
                
                # Paho 的网络线程发送报文，在 HA 循环中完成资格检查和提交。
                self._mqtt_client.publish(topic, json.dumps(mqtt_message), qos=0, retain=False)
                _LOGGER.debug("防抖后MQTT推送完成: %s", entity_id)
            
        except asyncio.CancelledError:
            _LOGGER.debug("防抖定时器被取消: %s", entity_id)
        except Exception as e:
            _LOGGER.error("防抖推送时出错: %s", str(e))
    
    async def _handle_connection_success(self):
        """处理连接成功。"""
        if self._shutting_down:
            return
        _LOGGER.info("MQTT连接成功处理")
        
        # 记录启动时间，开始缓冲期
        self._startup_time = time.time()
        _LOGGER.info("开始 %s 秒的启动缓冲期，期间不推送MQTT消息", self._startup_grace_period)
        
        # 更新连接状态
        self._connected = True
        
        # 取消重连任务
        if self._reconnect_task:
            self._reconnect_task.cancel()
            self._reconnect_task = None

        
        self.async_set_updated_data(await self._async_update_data())
        
        # 发送连接信号
        async_dispatcher_send(self.hass, SIGNAL_MQTT_CONNECTED)
    
    async def _handle_connection_failure(self):
        """处理连接失败。"""
        if self._shutting_down:
            return
        _LOGGER.error("无法连接到MQTT服务器 %s:%s (尝试次数: %s)", 
                     self.mqtt_url, self.mqtt_port, self._reconnect_attempt)
        
        # 旧连接中待发送的状态不能留到重连后补发。
        self._connected = False
        self._discard_pending_state_reports()

        self.async_set_updated_data(await self._async_update_data())

        # 发送断连信号
        async_dispatcher_send(self.hass, SIGNAL_MQTT_DISCONNECTED)
        
        # 增加重连尝试计数
        self._reconnect_attempt += 1
        
        # 启动重连，但避免重复创建重连任务
        # 检查任务是否存在、是否已完成或是否处于异常状态
        if not self._reconnect_task or self._reconnect_task.done():
            _LOGGER.info("创建新的重连任务")
            # 取消可能存在的旧任务
            if self._reconnect_task:
                self._reconnect_task.cancel()
            self._reconnect_task = self.hass.async_create_task(
                self._reconnect_with_delay()
            )
        else:
            _LOGGER.info("重连任务已存在，不再创建新任务")
    
    async def _reconnect_with_delay(self):
        """延迟后重新连接。"""
        # 指数退避重连策略，但限制最大延迟
        delay = min(MQTT_RECONNECT_INTERVAL * (1 + self._reconnect_attempt * 0.5), 60)
        _LOGGER.info("将在 %.1f 秒后尝试第 %s 次重新连接MQTT服务器", 
                    delay, self._reconnect_attempt + 1)
        
        try:
            await asyncio.sleep(delay)
            if not self._manual_disconnect:  # 只有在非手动断开的情况下才尝试重连
                success = await self.async_connect()
                if not success and not self._manual_disconnect:
                    # 如果连接失败且不是手动断开，则立即安排下一次重连尝试
                    _LOGGER.warning("连接尝试失败，准备下一次重连")
                    # 直接递归调用，避免创建过多任务
                    self._reconnect_task = self.hass.async_create_task(
                        self._reconnect_with_delay()
                    )
        except asyncio.CancelledError:
            _LOGGER.info("重连任务已取消")
        except Exception as e:
            _LOGGER.error("重连过程中发生错误: %s，将在下次尝试", str(e))
            # 即使发生异常，也要确保安排下一次重连
            if not self._manual_disconnect:
                self._reconnect_task = self.hass.async_create_task(
                    self._reconnect_with_delay()
                )
    
    async def async_disconnect(self):
        """断开与MQTT服务器的连接。"""
        # 设置手动断开标志，阻止旧回调和防抖任务重新产生工作
        self._manual_disconnect = True
        self._shutting_down = True
        lifecycle_tasks = [task for task in (self._connect_task, self._reconnect_task)
                           if task is not None and not task.done() and task is not asyncio.current_task()]
        for task in lifecycle_tasks:
            task.cancel()
        self._connect_task = None
        self._reconnect_task = None
        if lifecycle_tasks:
            await asyncio.gather(*lifecycle_tasks, return_exceptions=True)
        debounce_tasks = self._discard_pending_state_reports()
        if debounce_tasks:
            await asyncio.gather(*debounce_tasks, return_exceptions=True)
        
        # 停止消息处理
        self._processing = False
        if self._queue_processor_task:
            self._queue_processor_task.cancel()
            try:
                await self._queue_processor_task
            except asyncio.CancelledError:
                pass
            self._queue_processor_task = None
        
        # 停止MQTT客户端
        if self._mqtt_client:
            try:
                # 先发布断开消息
                try:
                    self._mqtt_client.publish(
                        "testtopic/info", 
                        f"Disconnected: client_id={self.client_id}", 
                        qos=0, 
                        retain=False
                    )
                    # 发布断开状态消息
                    self._mqtt_client.publish(
                        topic=f"{MQTT_COMMAND_TOPIC}/{self.username}/status",
                        payload=json.dumps({"status": "disconnected"}),
                        qos=1,
                        retain=True
                    )
                except Exception:
                    pass
                
                # loop_stop 会 join Paho 网络线程，必须放到执行器，避免阻塞 HA 事件循环
                client = self._mqtt_client
                self._mqtt_client = None
                await self.hass.async_add_executor_job(self._stop_client, client)
            except Exception as e:
                _LOGGER.error("断开MQTT连接时出错: %s", str(e))
            self._mqtt_client = None
        
        # 更新连接状态
        self._connected = False
        
        # 取消重连任务
        self._reconnect_task = None
        
        self.async_set_updated_data(await self._async_update_data())
        
        _LOGGER.info("已断开与MQTT服务器的连接")
    
    @staticmethod
    def _stop_client(client):
        """在线程池中停止并断开 Paho 客户端，避免阻塞 HA 事件循环。"""
        try:
            client.loop_stop()
        finally:
            client.disconnect()

    def _discard_pending_state_reports(self) -> list[asyncio.Task]:
        """在 HA 事件循环中取消防抖任务并丢弃尚未发送的状态。"""
        tasks = list(self._debounce_timers.values())
        for task in tasks:
            task.cancel()
        self._debounce_timers.clear()
        self._pending_mqtt_publishes.clear()
        while not self._message_queue.empty():
            self._message_queue.get_nowait()
            self._message_queue.task_done()
        return tasks

    def _state_reporting_enabled(self) -> bool:
        """接收事件、防抖结束和 HTTP 出队时均要求 MQTT 在线且会员有效。"""
        return (
            not self._shutting_down
            and self._connected
            and self._mqtt_client is not None
            and self._mqtt_client.is_connected()
            and self._vip_type in _REPORTING_VIP_TYPES
            and self._vip_expire_time is not None
            and self._vip_expire_time > time.time()
        )

    async def _process_initinfo_message(self, client, payload_json):
        """在 HA 事件循环更新会员资格和待上报的状态。"""
        if self._shutting_down or client is not self._mqtt_client:
            return

        was_enabled = self._state_reporting_enabled()
        data = payload_json.get("data")
        vip = data.get("vip") if isinstance(data, dict) else None
        if not isinstance(vip, dict):
            vip = {}

        vip_type = vip.get("vip_type")
        self._vip_type = vip_type if isinstance(vip_type, str) else None
        expiry = vip.get("vip_time")
        self._vip_expire_time = None
        if type(expiry) is int or (isinstance(expiry, str) and expiry.isascii() and expiry.isdecimal()):
            try:
                timestamp = int(expiry)
                # 到期时间也会用作 HA 时间戳传感器的状态。
                datetime.datetime.fromtimestamp(timestamp)
                self._vip_expire_time = timestamp
            except (ValueError, OverflowError, OSError):
                pass

        enabled = self._state_reporting_enabled()
        if not was_enabled or not enabled:
            # 权益中断时丢弃旧状态，即使续费消息先于队列消费者也不会补发。
            self._discard_pending_state_reports()

        _LOGGER.info("更新 VIP 信息，类型=%s，到期时间=%s，设备状态上报=%s",
                     self._vip_type, self._vip_expire_time, enabled)
        self.async_set_updated_data(await self._async_update_data())

    async def async_shutdown(self, event=None):
        """当Home Assistant停止时关闭。"""
        # 移除事件监听器
        if self._unsub_state_listener:
            self._unsub_state_listener()
            self._unsub_state_listener = None

        if self._unsub_stop_listener:
            unsub_stop_listener = self._unsub_stop_listener
            self._unsub_stop_listener = None
            if event is None:
                unsub_stop_listener()

        # 停止消息处理
        self._processing = False
        if self._queue_processor_task:
            self._queue_processor_task.cancel()
        
        # 断开MQTT连接
        await self.async_disconnect()
    
    @callback
    def _state_changed_listener(self, event):
        """监听实体状态变化事件。"""
        entity_id = event.data.get("entity_id")
        
        # 检查是否为我们要监听的实体
        if entity_id in self.entities and self._state_reporting_enabled():
            new_state = event.data.get("new_state")
            
            # 如果状态变化不为None
            if new_state is not None:
                self._add_to_queue(new_state)

    async def _sync_device_entities_async(self, entities: list[str]):
        """同步设备实体列表到Web服务器。"""
        if isinstance(entities, list):
            _LOGGER.debug('开始同步实体列表')
            entity_list = []
            for entity in entities:
                state: State = self.hass.states.get(entity)
                if isinstance(state, State):
                    # 使用序列化函数处理 datetime 等特殊类型
                    entity_dic = _serialize_for_json(state.as_dict())
                    entity_list.append(entity_dic)
            _LOGGER.debug(f'同步设备实体列表:{entity_list}')
            post_device_data = {
                'type': 'syncentity',
                'data': entity_list,
                'openid': self.username,
                'secret': self.password
            }
            await self._post_data(
                f'{self.web_url.rstrip("/")}{CONST_POST_SYNC_DEVICE_URL}',
                post_device_data
            )
            _LOGGER.debug('同步实体列表完成')
    
    async def _call_service_async(self, data: dict) -> None:
        """调用Home Assistant服务。"""
        _LOGGER.debug(f'调用Home Assistant服务: {data}')
        service = data.get('service')
        s_data = data.get('service_data')
        entity_id = data.get('entity_id')
        
        if not isinstance(entity_id, str) or entity_id not in self.entities:
            _LOGGER.warning("拒绝控制未授权实体: %s", entity_id)
            return
        if not isinstance(service, str) or service not in {
            "turn_on", "turn_off", "toggle", "open_cover", "close_cover", "stop_cover",
            "set_cover_position", "set_temperature", "set_hvac_mode", "set_fan_mode",
            "set_percentage", "set_preset_mode", "press", "trigger",
        }:
            _LOGGER.warning("拒绝不支持的服务: %s", service)
            return

        domain = entity_id.split('.')[0]
        allowed_keys = {
            "brightness": "brightness", "brightness_pct": "brightness_pct", "color_temp": "color_temp",
            "color_temp_kelvin": "color_temp_kelvin", "rgb_color": "rgb_color", "position": "position",
            "temperature": "temperature", "target_temp_high": "target_temp_high", "target_temp_low": "target_temp_low",
            "hvac_mode": "hvac_mode", "fan_mode": "fan_mode", "percentage": "percentage", "preset_mode": "preset_mode",
        }
        source_data = s_data if isinstance(s_data, dict) else {}
        s_data = {key: source_data[key] for key in allowed_keys if key in source_data}
        s_data['entity_id'] = entity_id

        _LOGGER.debug("调用 Home Assistant 服务: domain=%s service=%s entity=%s", domain, service, entity_id)
        await self.hass.services.async_call(
            domain=domain, service=service, service_data=s_data, blocking=False
        )
    
    async def _post_data(self, api_url: str, message: dict) -> bool:
        """向Web服务器发送POST请求。"""
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(
                    api_url, 
                    json=message,
                    headers={"Content-Type": "application/json"},
                    timeout=10
                ) as response:
                    if response.status >= 200 and response.status < 300:
                        self._messages_processed += 1
                        _LOGGER.debug(
                            "消息发送成功: 状态码=%s, URL=%s", 
                            response.status, api_url
                        )
                        return True
                    else:
                        self._messages_failed += 1
                        resp_text = await response.text()
                        _LOGGER.error(
                            "消息发送失败: 状态码=%s, URL=%s, 响应=%s", 
                            response.status, api_url, resp_text
                        )
                        return False
        except Exception as e:
            self._messages_failed += 1
            _LOGGER.error("发送HTTP请求时出错: %s, URL=%s", str(e), api_url)
            return False
