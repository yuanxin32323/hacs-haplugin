# Haplugin - 小度语音控制 Home Assistant

[![hacs_badge](https://img.shields.io/badge/HACS-Custom-41BDF5.svg)](https://github.com/hacs/integration)
[![version](https://img.shields.io/badge/version-0.1.12-blue.svg)](https://github.com/yuanxin32323/hacs-haplugin/releases)

通过小度智能音箱语音控制 Home Assistant 设备的集成插件。

## ✨ 功能特点

- 🎤 **语音控制**：通过小度音箱语音控制 HA 设备
- 🔄 **实时同步**：会员有效时，自动上报所选设备的状态变化
- 🔑 **多 Token 支持**：可添加多个 HaPlugin Token，分别同步不同账号或项目
- 📱 **多设备支持**：支持灯光、开关、空调、风扇、窗帘、场景等
- 🏨 **双版本支持**：支持家庭版和酒店版小度音箱

## 📦 支持的设备类型

| 类型         | 说明        |
| ------------ | ----------- |
| light        | 灯光        |
| switch       | 开关        |
| climate      | 空调/恒温器 |
| fan          | 风扇        |
| cover        | 窗帘/门     |
| scene        | 场景        |
| button       | 按钮        |
| input_button | 输入按钮    |
| water_heater | 热水器      |

## 🚀 安装方式

### 方式一：通过 HACS 安装（推荐）

1. 确保已安装 [HACS](https://hacs.xyz/)
2. 在 HACS 中点击右上角 **⋮** → **自定义存储库**
3. 添加存储库地址：`https://github.com/yuanxin32323/hacs-haplugin`
4. 类别选择：**Integration**
5. 点击 **添加** → 搜索 **Haplugin** → 点击 **下载**
6. 重启 Home Assistant

### 方式二：手动安装

1. 下载本仓库的 `custom_components/haplugin` 文件夹
2. 将 `haplugin` 文件夹复制到 Home Assistant 的 `custom_components` 目录
3. 重启 Home Assistant

## ⚙️ 配置步骤

### 1. 获取 Token

访问 [https://smarthome.haplugin.com](https://smarthome.haplugin.com) 注册账号并获取 Token。

### 2. 添加集成

1. 进入 Home Assistant → **设置** → **设备与服务**
2. 点击右下角 **添加集成**
3. 搜索 **Haplugin**
4. 输入从网站获取的 Token
5. 选择要同步的设备类型
6. 选择要同步的具体设备
7. 完成配置

如需接入多个账号或项目，可重复添加 Haplugin 集成并输入不同 Token。相同 Token 不能重复添加。

每个 Token 按所属账号的会员信息独立判断。集成从原有 MQTT 命令主题 `ha2xiaodu/command/<openid>` 的 `initinfo` 消息读取会员类型和到期时间。免费、已到期或尚未收到有效会员信息的账号会暂停通过 HTTPS 和 MQTT 上报设备状态变化。开通或续费后，在线集成收到有效会员信息后恢复上报资格。如果本次通知发送失败，集成会在下次 MQTT 认证成功后重新获取会员信息。

MQTT 首次连接或重连成功后的前 30 秒内，集成直接丢弃设备状态变化，不会补发。30 秒后，会员仍有效时，集成只上报此后发生的新变化。这条规则同时适用于 HTTPS 和 MQTT 上报。

### 3. 绑定小度

按照网站说明，在小度 App 中绑定账号即可使用语音控制。

## 🔧 修改配置

配置完成后，可以随时修改设置：

1. 进入 **设置** → **设备与服务** → **Haplugin**
2. 点击 **配置**
3. 选择要修改的内容：
   - 🔑 **修改 Token**：更换账号或刷新连接
   - 📱 **修改同步设备**：增减需要同步的设备

## 📊 状态传感器

集成会创建以下传感器实体：

| 传感器                | 说明                       |
| --------------------- | -------------------------- |
| Haplugin 连接状态     | MQTT 连接状态（在线/离线） |
| Haplugin VIP 类型     | 当前 VIP 等级              |
| Haplugin VIP 到期时间 | VIP 到期时间               |

## ❓ 常见问题

**Q: 连接状态一直显示离线？**  
A: 请检查 Token 是否正确，或尝试重新输入 Token。

**Q: 设备无法被小度发现？**  
A: 确保设备已添加到同步列表，并在小度 App 中重新搜索设备。

**Q: 如何更新集成？**  
A: 如果通过 HACS 安装，在 HACS 中更新即可。手动安装需重新下载替换文件。

## 📝 更新日志

### v0.1.12 · 2026-12-05

- MQTT 首次连接或重连成功后的前 30 秒内，集成直接丢弃设备状态变化，不会补发。30 秒后，会员仍有效时，集成只上报此后发生的新变化。[发布说明](https://github.com/yuanxin32323/hacs-haplugin/releases/tag/v0.1.12)

### v0.1.11 · 2026-12-05

- 修复 MQTT 重连后 30 秒内的设备状态漏报。缓冲期间，每台设备只保留最新状态。缓冲结束时，会员仍有效才会上报。[发布说明](https://github.com/yuanxin32323/hacs-haplugin/releases/tag/v0.1.11)

### v0.1.10 · 2026-12-04

- 会员有效时，集成通过 HTTPS 和 MQTT 上报所选设备的状态变化。免费、会员到期或尚未收到有效会员信息时，上报暂停。设备清单同步和已授权的设备控制仍可使用。
- 开通或续费后，支持会员变更通知的服务端会通过 MQTT 告知在线集成。集成收到有效会员信息后，从下一次设备状态变化起恢复上报。重新连接时也会获取会员信息。
- 改进了 MQTT 重连和集成卸载时的连接清理，加强了设备控制参数校验，并修复了会员到期时间传感器的时区显示。[发布说明](https://github.com/yuanxin32323/hacs-haplugin/releases/tag/v0.1.10)

### v0.1.8 · 2026-06-01

- 新增 HaPlugin 图标，方便在 HACS 和 Home Assistant 中识别集成。[发布说明](https://github.com/yuanxin32323/hacs-haplugin/releases/tag/v0.1.8)

### v0.1.7 · 2026-06-01

- 同步设备改为逐个勾选。编辑设备时会保留之前已选、但在当前列表中暂未显示的设备。
- 修复 Home Assistant 停止时因重复移除监听器而产生的错误日志。[发布说明](https://github.com/yuanxin32323/hacs-haplugin/releases/tag/v0.1.7)

### v0.1.6 · 2026-05-25

- Token 支持携带脱敏手机号，用于区分多个账号配置项
- 配置项标题优先显示脱敏手机号，减少多 Token 场景下的识别成本。[版本标签](https://github.com/yuanxin32323/hacs-haplugin/tree/v0.1.6)

### v0.1.5

- 支持添加多个 Token，每个 Token 对应独立配置项
- 阻止重复添加相同 Token
- 收紧旧实体迁移范围，避免多个配置项之间互相影响

### v0.1.3 · 2026-01-09

- MQTT 连接后增加 30 秒启动缓冲。同一设备在 0.5 秒内连续变化时，合并上报最后一次状态。[版本标签](https://github.com/yuanxin32323/hacs-haplugin/tree/v0.1.3)

### v0.1.2 · 2026-01-04

- 修复编辑同步设备时，原先已选设备没有自动勾选的问题。[版本标签](https://github.com/yuanxin32323/hacs-haplugin/tree/v0.1.2)

### v0.1.1

- 优化设备选择流程，支持按类型分步选择
- 新增修改 Token 功能
- 界面优化和 Bug 修复

### v0.1.0

- 初始版本发布

## 📄 许可证

MIT License

## 🔗 相关链接

- [官方网站](https://smarthome.haplugin.com)
- [问题反馈](https://github.com/yuanxin32323/hacs-haplugin/issues)
