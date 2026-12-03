# 荣耀 MagicOS「高耗电应用」提醒判定参考

> 本文整理自对系统组件的静态分析与只读运行时观测，用于理解提醒的触发口径、排查方向和应用侧的可行优化；不是厂商公开规范，也不构成对任何具体版本的行为承诺。阈值、组件名与文案可能随 ROM 版本、机型或云端配置变化。
>
> 本文已脱敏：不含机型、序列号、系统版本号、UID、应用清单、用户数据或本机实测计数；文中的命令均为只读查询。

## 1. 结论速览

- 提醒由**系统管家**（`com.hihonor.systemmanager`）发出，但它只负责文案与交互；**判定**发生在 PowerGenie（`com.hihonor.powergenie`，其 `powergenius` 服务运行在智慧引擎 `com.hihonor.iaware` 进程里）。
- 判定不是按“耗电百分比”，而是按**应用行为类型 + 熄屏期行为次数 + 行为速率**打分：闹钟、定位、唤醒锁、Wi-Fi/蓝牙扫描、后台网络、CPU 高负载、阻止息屏、自启动等各有独立权重和次数门槛。
- 一个应用要进入提醒，通常需要：熄屏统计、未充电、等级 ≥ 2、不在系统应用/无图标/默认输入法/前台/黑名单等豁免名单内。
- PowerGenie 通过广播 `hihonor.intent.action.PG_FOUND_WASTE_POWER_APP` 把 `pkgList` 与 `reasonList` 交给系统管家；`reasonList` 已经是**展示类别**（应用类为 0–5，服务/设备类另有类别），不是原始功耗类型。
- 系统管家按类别套用固定文案（如“后台频繁刷新”“频繁唤醒系统”），并做同包名去重；熄屏时先入队，之后补发。
- 判断口径对“常驻长连接应用”天然不友好：只要熄屏期有稳定的网络活动，次数很容易越过门槛，应用侧能降低频率但通常无法完全避免。

## 2. 组件与数据流

```text
电池统计 / 网络统计 / 屏幕与充电状态 / 应用类型与图标
        │
        ▼
PowerGenie（com.hihonor.powergenie；powergenius 服务）
   ├─ APwLevelAnalysis   行为次数 → 类型 + 等级
   ├─ APwActAnalysis     按类型复核、过滤（前台、应用类型、多窗口等）
   └─ HighPowerPolicy    类型 → 展示类别，决定是否升级为“异常”
        │  广播 PG_FOUND_WASTE_POWER_APP
        │  （携带 pkgList / reasonList / 各类统计）
        ▼
系统管家（com.hihonor.systemmanager）
   ├─ 接收广播（HandlePgWastePower 一类处理器）
   ├─ 资源映射：类别 → 标题/正文/按钮
   ├─ 同包名去重、前台与开关检查
   └─ 发送通知（“发现高耗电应用”，操作“结束运行”）
```

关键组件：

| 组件 | 说明 |
|---|---|
| `com.hihonor.powergenie` | PowerGenie 应用层，安装位置通常为 `/system/app/HAware/HAware.apk`（路径随版本可能不同） |
| `powergenius` | 由 PowerGenie 注册的 binder 服务，dump 输出以 `POWER GENIUS DUMP` 开头 |
| `com.hihonor.iaware` | 承载 `powergenius` 服务的进程（智慧引擎） |
| `com.hihonor.systemmanager` | 系统管家，负责通知、耗电页与“结束运行”动作 |
| `libpowergenie_native3.so` | 仅承担事件钩子/日志转发，不包含本文明的主要判定逻辑 |

## 3. 功耗类型与定级

### 3.1 类型编号

| 编号 | 内部名 | 含义 |
|---:|---|---|
| 1 | alarm | 闹钟/定时唤醒 |
| 2 | gps | GPS 定位 |
| 3 | sensor | 传感器占用 |
| 4 | wakelock | 唤醒锁 |
| 5 | cpu | CPU 占用 |
| 6 | autostart | 自启动 |
| 7 | wifi scan | Wi-Fi 扫描 |
| 8 | bt scan | 蓝牙扫描 |
| 9 | net traffic | 后台网络流量 |
| 10 | cpu high load | CPU 高负载 |
| 11 | block screen timeout | 阻止息屏 |
| 12 | net location | 网络定位 |
| 13 | ble scan | BLE 扫描 |
| 14 | hibernation power | 休眠态累计功耗 |
| 15 | freq acq permission | 频繁申请权限 |
| 16 | media code | 媒体编解码 |

### 3.2 权重与次数门槛

行为权重（用于折算“速率”）：

| 类型 | 1 alarm | 2 gps | 3 sensor | 4 wakelock | 6 autostart | 7 wifi | 8 bt | 9 net | 12 net-loc |
|---|---|---|---|---|---|---|---|---|---|
| 权重 | 1500 | 120 | 180 | 50 | 900 | 120 | 60 | 700 | 10 |

次数门槛（`{类型, 1 级, 2 级, 3 级}`，达到右列即该级）：

```text
1  alarm     3      12     40
2  gps       120    300    600
3  sensor    10     300    600
4  wakelock  120    300    600
6  autostart 5      20     40
7  wifi      10     180    360
8  bt        120    300    600
9  net       3      30     60
10 cpu-load  0      300    600
11 阻止息屏  0      180    600
12 net-loc   180    1800   3600
```

### 3.3 等级计算

对同时具备“速率”和“次数”两套口径的类型，等级取两者的较小值：

```text
速率分 = 权重 × 10 × 次数 ÷ 持续时间（秒）
速率档：≥100 → 3 级；≥50 → 2 级；≥5 → 1 级；否则 0
次数档：见 3.2 表
最终等级 = min(速率档, 次数档)
```

含义：**次数多但分布很稀**（窗口很长）不会升级；**短时间刷屏**才会。以网络流量（权重 700）为例，3 级既要求次数 ≥ 60，也要求折算速率达到 100；速率条件等价于“平均每 70 秒至少一次活动”，所以长时间稀疏的活动不会升级。

部分类型只有单一口径：例如阻止息屏直接用累计时长计档，CPU 高负载直接用累计时长计档，唤醒锁只用累计时长计档；闹钟类会用“次数 × 间隔”折算总时长。

### 3.4 只有达到“异常”才会提醒

`APwActAnalysis` 里每个类型都会给出等级并做一次过滤，只有被判定为“异常”才升级；等级 1 通常只记录诊断，不弹通知。网络流量类型的额外过滤：

- 等级 3：若应用属于特定应用类型（编号 2/3/11，推断为视频/游戏等前台高流量类别），且折算速率 ≤ 10 次/分钟，则不按异常处理。
- 等级 2：上述应用类型直接跳过。
- 等级 1：只上报“notify”标记，不升级。

此外，充电中、CTS/Monkey 测试中、USB 充电中的 `system_server_binder` 等场景会整体跳过或特殊处理。

## 4. 类型到提醒文案的映射

PowerGenie 在广播前把原始类型映射成 0–7 的**展示类别**；应用类由类型表得到 0–5，服务/设备类走另外的检测路径。系统管家直接按类别取文案：

| 类别 | 来源类型 | 正文资源名 | 中文文案（示例） |
|---:|---|---|---|
| 0 | 1 闹钟 | `notification_high_wakeup` | “%s”频繁唤醒系统，耗电过快，建议结束运行 |
| 1 | 4 唤醒锁、6 自启动、10 CPU 高负载、11 阻止息屏、14 休眠功耗 | `notification_prevent_sleep` | “%s”阻止系统休眠，耗电过快，建议结束运行 |
| 2 | 2 GPS、12 网络定位 | `notification_gps_consume` | “%s”频繁定位，耗电过快，建议结束运行 |
| 3 | 9 后台网络 | `notification_freq_refreshes` | “%s”后台频繁刷新，耗电过快，建议结束运行 |
| 4 | 8 蓝牙扫描 | `notification_bt_scan` | “%s”后台蓝牙持续扫描，耗电过快，建议结束运行 |
| 5 | 7 Wi-Fi 扫描 | `notification_wlan_scan` | “%s”后台 Wi-Fi 频繁扫描，耗电过快，建议结束运行 |
| 6 | 服务类结果 | `notification_high_service` | 检测到“%s”后台高耗电，建议关闭该服务 |
| 7 | 服务类结果（特征型） | `notification_feature_high_service` | 检测到“%s”短时间内耗电较高，建议关闭该服务 |

- 类型 3 传感器、5 CPU 占用、13 BLE 扫描映射为 `-1`，**不产生提醒**；15/16 等类型也不走本文的提醒链路。
- 多条应用同时命中时使用汇总文案 `notification_mutil_waster_power`（“多个应用耗电过快，建议结束运行”）。
- 标题对应资源 `super_high_power_notify_title3`（应用）、`super_high_power_notify_title4`（服务）、`super_high_power_device_notify_title`（设备），正文格式串统一为“%s”占位。
- 用户可见的“原因”字段另有资源 `power_rogue_reason_*`（后台蓝牙扫描、后台频繁刷新、后台 Wi-Fi 扫描、频繁定位、阻止休眠、频繁唤醒系统）。

## 5. 抑制与豁免条件

判定链路上有大量“即使超标也不提醒”的门槛。按执行顺序整理：

### 5.1 PowerGenie 侧

| 条件 | 行为 |
|---|---|
| 充电中 / CTS / Monkey | 跳过分析（USB 充电下的 `system_server_binder` 例外） |
| 熄屏期间 | 多数类型只在熄屏窗口累计，亮屏数据不计入 |
| 应用不在管控范围 | 直接跳过（`isCtrlScope` 为假） |
| 系统应用 | 不提醒 |
| 无桌面图标 | 不提醒（无入口的应用无法“结束运行”） |
| 默认输入法 | 不提醒 |
| 多窗口前台应用 | 不提醒 |
| 有悬浮窗/置顶视图 | 不提醒 |
| 命中 `LIST_APP_HIGH_POWER_NOTIFICATION_CONFIG` 通知黑名单配置 | 不提醒 |
| 微软“手机连接”处于活动磁贴 | 不提醒 |
| 克隆应用正在数据同步 | 不提醒 |
| 闹钟类：唤醒次数 ≤ 5 | 不进入 |
| 唤醒锁：亮屏或累计不足 | 不进入 |
| 同一应用 24 小时内已发过提醒（部分类型） | 不重复 |
| 用户清理过该应用 ≥ 3 次，且频繁后台 binder 次数 ≥ 3 | 不提示“频繁后台”类 |
| 系统应用出现频繁后台 binder | 不提示 |
| 开启“省电/极限省电”模式 | 满足条件时直接执行异常处置，而不是只提醒 |
| 已连接 VPN | 超省电模式的异常处置会跳过该应用 |

> 注意：“电池优化不优化”“待机保护”这类名单与本文的提醒判定是两套逻辑，进入不优化名单**不代表**不会被提醒。

### 5.2 系统管家侧

| 条件 | 行为 |
|---|---|
| 通知开关关闭（`Settings.System` 的 `power_intensive_prompt_switch` = 0） | PowerGenie 记录“高耗电提醒已关闭”，不再广播 |
| 熄屏 | 先把结果入队，稍后补发，避免在熄屏时打扰 |
| 补发时应用在前台 | 跳过该次提醒 |
| 同一包名已提醒过（本地 `notified_pkg` 记录） | 去重，不重复弹 |
| 通知被用户关闭/渠道被禁用 | 系统层面不再展示 |

## 6. 通知的属性与“结束运行”

| 属性 | 值 / 行为 |
|---|---|
| 通知 ID | 系统管家内固定常量（不同版本可能调整） |
| 渠道 | 高重要性渠道，带提示音，可悬浮 |
| 强调色 | 红色（`0xFFFA2A2D`），通知栏整体着色 |
| 样式 | `BigTextStyle`，正文即原因文案 |
| 操作 | “结束运行”按钮；点击发送 `hihonor.intent.action.NOTIFICATION_CLOSE_APP` 广播，携带 `packageListStr` |
| 删除 | 用户划掉时发送 deleteIntent 广播，系统管家清理对应状态 |
| 点击正文 | 打开系统管家的相关页面 |

## 7. 只读观测方法

以下命令都不修改系统状态。部分数据需要系统权限，普通 `adb shell` 只能读到公开字段。

```bash
# 1) PowerGenie 状态：开关、熄屏流量计数、后台服务运行时长、阈值等
adb shell dumpsys powergenius -a

# 2) 实时日志：等级计算、类型复核、策略闸门、广播
adb shell logcat -b all -s APwLevelAnalysis APwActAnalysis HighPowerPolicy BroadcastAdapter

# 3) 已发出的提醒（含标题、正文、动作、创建时间）
adb shell dumpsys notification --noredact

# 4) 提醒总开关（1 开启 / 0 关闭）
adb shell settings get system power_intensive_prompt_switch
```

`dumpsys powergenius -a` 中值得关注的字段：

| 字段 | 含义 |
|---|---|
| `HighPowerRemindDisable` | 提醒是否被用户关闭（由上面的设置项换算） |
| `Total Screen Off Traffic Count` | 按 uid 统计的熄屏网络活动次数（判定网络类提醒的核心输入） |
| `App Backgroud Mode` | 各应用后台服务运行情况（`bgRunning` 等） |
| `mHighPowerNotificationTime` / `Count` | 提醒历史（推断用于去重） |

> 系统管家的“异常耗电应用”数据库通过 ContentProvider 暴露，但需要系统权限；普通 shell 查询会被拒绝，不要尝试绕过。

## 8. 对应用开发者的含义

### 8.1 会触发提醒的典型行为

- 熄屏后仍有稳定的网络请求（轮询、心跳、保活、定时刷新）。
- 长时间持有唤醒锁，或频繁唤醒 CPU。
- 高频闹钟、自启动、Wi-Fi/蓝牙扫描。
- 前台服务在后台长期运行，并伴随上述行为之一。

### 8.2 可以做的

- 把后台网络活动改为事件驱动，减少定时轮询。
- 空闲时断开或挂起远端连接，按需重连（本地监听保留）。
- 合并多连接的心跳，把多条会话收敛到同一时间窗口。
- 失败重连使用退避与休眠，避免网络抖动时连续重试。
- 只在用户可见时刷新通知和界面；熄屏时合并通知更新。
- 长连接场景下，向用户说明“提醒来自后台网络活动统计”，并给出关闭提醒开关或加入厂商白名单的路径。

### 8.3 不建议做的

- 用常驻 `PARTIAL_WAKE_LOCK`、`WifiLock`、双进程互拉、无声音频、1 像素 Activity 等方式对抗统计：既增加耗电，也容易被系统识别并惩罚。
- 把前台服务类型伪装成媒体、定位等类别：违反应用商店政策。
- 猜测阈值并做“刚好不触发”的规避：统计窗口、应用类型和云端配置都可能变化。

### 8.4 应用侧无法控制的部分

- 具体的统计窗口长度、计数粒度和云端下发的白名单，应用无法读取也无法修改。
- 系统管家侧的文案、通知 ID、去重时长与开关名称可能随版本调整。
- “不优化/待机保护”名单不豁免本文的提醒判定。

## 9. 证据边界与版本风险

- **静态分析**：PowerGenie 的核心判定在 `com.hihonor.powergenie` 的 dex 中（类型、权重、次数门槛、闸门、广播），系统管家的文案与通知逻辑在 `com.hihonor.systemmanager` 的 dex 与 `resources.arsc` 中。本文的数值均来自这些实现。
- **运行时观测**：通过只读 dump、日志与通知服务状态确认了链路与字段，但没有做大规模样本统计。
- **可能被覆盖**：PowerGenie 的云端配置资源是加密的，部分阈值、应用类型和黑名单可能由云端下发覆盖；系统管家同样存在云端配置。本文数值应视为**基线**，不是最终线上值。
- **版本差异**：不同 MagicOS/HarmonyOS 版本、不同机型（尤其是省电策略差异）可能调整权重、门槛、文案和开关名。升级后应重新核对。
- **统计口径**：文中“次数”是应用层可观测的行为计数，与系统内部的网络事件计数不保证一一对应，不能用应用侧计数直接推算是否会触发提醒。

## 10. 术语与资源名索引

| 名称 | 说明 |
|---|---|
| `APwLevelAnalysis` | 日志 tag：行为次数折算等级 |
| `APwActAnalysis` | 日志 tag：按类型复核、过滤、升级异常 |
| `HighPowerPolicy` | 日志 tag：类型到展示类别、闸门与广播 |
| `BroadcastAdapter` | 日志 tag：向系统管家发广播 |
| `notification_freq_refreshes` | 文案资源：后台频繁刷新 |
| `notification_high_wakeup` | 文案资源：频繁唤醒系统 |
| `notification_prevent_sleep` | 文案资源：阻止系统休眠 |
| `notification_gps_consume` | 文案资源：频繁定位 |
| `notification_wlan_scan` / `notification_bt_scan` | 文案资源：Wi-Fi / 蓝牙扫描 |
| `notification_mutil_waster_power` | 文案资源：多个应用同时耗电 |
| `power_rogue_reason_bg_data_refresh` | 页面显示的原因：后台频繁刷新 |
| `power_intensive_prompt_switch` | 系统设置项：高耗电提醒开关 |
| `PG_FOUND_WASTE_POWER_APP` | PowerGenie → 系统管家的广播动作 |
| `NOTIFICATION_CLOSE_APP` | “结束运行”按钮发出的广播动作 |

应用侧的对应优化记录见同目录的《系统高耗电提醒优化计划》，这里不再重复实现细节。
