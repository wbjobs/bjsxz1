# userIds 直发推送 设计文档

- 日期：2026-06-15
- 范围：ipush 推送服务，新增「按 userId 批量直发」能力，与现有 room 推送共用回执 / 离线 / 统计链路。

## 1. 背景与目标

线上业务很多场景拿到的是一批 `userId`，目前只能自行拼 `user_<id>` 房间名再走 room 推送。目标是在推送接口上原生支持 `userIds` 直发：

- 复用现有 room 推送的实时下发、回执（ack）、离线消息、统计链路，**不另起一条链路**。
- 正确处理同一用户多端在线。
- 对重复 `userId` 去重。
- **不改动现有 `except` 语义**。

## 2. 关键约束（来自现有实现）

- 连接握手后，每个 socket 自动加入 `room_` + `user_<userid>`；适配器存储时剥离 `room_`，落库房间名为 `user_<userid>`（`config.user_room_prefix = 'user_'`，`config.room_prefix = 'room_'`）。推送到某用户 = `room` 传 `user_<userid>`。
- 多端：同一用户的所有连接都在其 `user_<userid>` 房间内。
- 回执 `ackPush`（`src/socket/server.js`）：客户端只发 `{id}`，服务端 `hmget(msg, ['namespace','room'])`，**用消息上唯一的 `room`** 拼 ack key `ack_s_<platform>_{<nsp>_<room>}_<id>` 并 `sadd(socket.id)`。即「一条消息绑定一个 room 来记回执」。
- 离线 worker（`src/worker/message.js`）：按 `msg.room` 对 `t_a_r_c_s_/t_i_r_c_s_{nsp_room}` 做 `sdiff(ackKey)` 取未读/未送达端。
- 统计 `_updateStat`（`src/logic/push.js`）：**按 namespace**（分钟/小时/天），与房间无关，天然共用。
- 实时下发：`pushFn` 向 `home_broadcast_<nsp>` 发布 `[publishData, { rooms, except }]`；适配器 `broadcast` → `unionSid(rooms, except)` 已支持 **rooms 数组**，按 sid 在 Map 中去重，`onlineClientCount` 累加一次并 `hincrby` 一次。
- `except` 是单个 socket.id（握手重写后的 `nsp#userid#platform-uuid`），在 `unionSid` 中按 sid 剔除。

## 3. 设计决策（已与使用者确认）

1. **实现方式：单消息 → 多用户房间。** 一次 userIds 调用生成一个消息 id，`rooms = 去重后 userIds 各自的 user_<id>`。实时、回执、离线、统计都把现有「单 room」泛化为「多 room」，**room 原路径不动**。
2. **`except` 维持现状：仅按 socket.id 排除**，userIds 路径原样传入 `unionSid`。
3. **`room` 与 `userIds` 互斥**：一次调用恰好提供其一。
4. **ack set 懒创建**：userIds 消息不预建 `__ack` 种子集合，首次 `ackPush` 时 `sadd` 懒创建。
5. **测试：轻量纯逻辑单测**（不依赖 Redis/socket），优先零新依赖。

## 4. API 契约

入口 `POST /api/auth/push`（`src/logic/server.js` 不改，body 透传，`namespace` 由鉴权注入）。

请求新增字段：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `userIds` | `string[]` | 目标用户 id 列表，与 `room` 互斥 |

校验规则（在 `src/logic/push.js` `pushFn`）：

- `room` 与 `userIds` **恰好一个**：两者都缺或都给 → 报错。
- `userIds` 路径：
  - 必须为非空数组。
  - 数量 ≤ 新增配置 `push_userids_max_limit`，超限报错。
  - 每个 id 复用现有 `config.userid_max_length` 与 `config.key_reg` 校验；任一非法 → 整体拒绝（与 `pushFn` / `transfer` 现有严格校验风格一致）。
  - 用 `Set` 去重后映射 `rooms = userIds.map(u => config.user_room_prefix + u)`。
- 其余字段（`pushData` / `except` / `apnsName` / `leaveMessage` / `extra` / `from` / `expire`）校验保持不变；`except` 仍校验为 string。

响应：与现状一致，返回 `{ id }`（单个消息 id）。

## 5. 数据模型变更

- 消息 hash（`msg_h_<id>`）：userIds 消息存 `userIds`（`JSON.stringify` 后的串），**不写 `room`**。room 消息保持写 `room`、不写 `userIds`。
- ack set：键格式不变（`ack_s_<platform>_{<nsp>_<room>}_<id>`），userIds 场景下 `<room>` 取各用户自身的 `user_<userid>`。**懒创建**，不预 seed `__ack`。
- 自增 id、`msg_l_<nsp>` 列表、`msg_temp_l_` 离线队列、`expire`、`_updateStat`：**每次调用仍只一条消息**，统计 +1，离线队列一条，不污染 namespace 消息列表。

## 6. 逐文件改动

### 6.1 `src/logic/push.js`（`pushFn`）
- `pick` 列表加入 `userIds`。
- 增加 room/userIds 互斥校验与 userIds 校验/去重（见 §4）。
- 存储：userIds 时把 `userIds`（JSON 串）写入消息 hash，跳过 `room` 字段；**跳过 ack set 预 seed**（懒创建）。room 路径保持原样（含 `__ack` seed）。
- 实时发布：userIds 时 `rooms = 去重后 user_<id> 数组`；room 时 `rooms = [room]`。`except` 一律原样带上。`publishData` 经 `pick` 自然不含 `room`（userIds 时 `data.room` 未定义）。

### 6.2 `src/socket/server.js`（`ackPush` 事件，约 90 行）
- `hmget` 增加读取 `userIds`。
- 消息含 `room` → 现有逻辑不变。
- 消息含 `userIds` → 用**连接自身**的 `user_<socket.handshake.userid>` 作为 room 拼 ack key，`sadd(socket.id)`（懒创建集合），`hincrby ackCount / ackIOSCount / ackAndroidCount` 不变。

### 6.3 `src/worker/message.js`（`_postMessage` / `postForIOS`）
- 消息含 `room` → 现有单房间逻辑不变。
- 消息含 `userIds` → `JSON.parse` 后循环各 `user_<id>` 房间，对每个房间执行与现有相同的 Android 未读列表写入 / iOS APNs 发送（ack key 取该房间维度，缺失即返回全集，符合「未确认即未读」语义）。
- 新增的 userIds 分支按正确的链式写法实现（`multi().lpush(...).ltrim(...).expire(...).exec()`）。

### 6.4 `src/logic/report-push.js`（`getFn`）
- 消息含 `room` → 现有逻辑不变（含 `__ack` pop）。
- 消息含 `userIds` → 循环各 `user_<id>` 房间，按平台聚合 `scard`；明细在 `report_push_ack_detail_max_limit` 阈值内时跨房间合并 `smembers`，并兼容「无 `__ack` 种子」（不假设末位是 `__ack`）。
- headline 计数（`ackCount` 等）来自消息 hash 字段，已由 `ackPush` 累加，天然正确。`listFn` 不变。

### 6.5 `src/config/index.js`（`defaultConfig`）
- 新增 `push_userids_max_limit`（单次 userIds 数量上限）。

## 7. 语义保证

- **`except`**：socket.id，原样传入 `unionSid` 过滤，逻辑零改动。
- **多端**：用户所有连接都在其 `user_<id>` 房间 → 单次广播覆盖全端；回执按连接(sid)记录；离线 worker 逐设备处理。
- **去重**：userIds 先 `Set` 去重；`unionSid` 再按 sid 兜底（即便房间重叠也不会重复下发）。

## 8. 复用与不改动项

- room 推送全链路、`home-adapter.js`（`broadcast`/`unionSid`）、`transfer`、`namespace`、HTTP 路由：**不改**。
- 所有新增行为仅在「消息含 `userIds`」分支生效。

## 9. 测试策略

- 把 userIds 的纯逻辑（room/userIds 互斥校验、数量与字符校验、去重、`userId → user_<id>` 映射）抽到可单测的纯函数，覆盖：
  - 互斥：两者都给 / 都不给 → 抛错。
  - userIds 空数组 / 超 `push_userids_max_limit` / 含非法 id → 抛错。
  - 重复 id 去重；映射前缀正确。
- 运行方式：优先零新依赖（Node 内置 `node:test` + `node:assert`），并补 `package.json` `test` 脚本。最终运行器在实现计划中确定。
- 不做集成测试（需 Redis/socket，成本高）。

## 10. 待定 / 风险（不在本次范围）

- 观察到 `src/worker/message.js` 现有 Android 离线分支存在一处疑似笔误（`expire(...)` 未链式到 `multi()` 上，作为裸调用），属既有问题，**不在本次改动范围**；新增 userIds 分支会按正确写法实现。是否一并修复待使用者决定。
