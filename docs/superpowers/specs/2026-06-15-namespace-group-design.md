# Namespace Group Design

> 命名空间组能力：主连接鉴权通过后，按配置自动接入一组子命名空间，保持各自房间隔离、回调鉴权和下线清理语义不变。

## 1. 背景与目标

### 现状问题

当前一个 client 只能手动连接单个子 namespace。多租户聚合场景下，前端需要自行维护多个 Socket.IO 连接，导致：
- 租户切换逻辑复杂
- 掉线重连时需逐个恢复连接，时序混乱
- 前端负担重，连接状态管理散乱

### 目标

- 客户端只维护一个主 socket 连接
- 服务端按配置自动接入一组子 namespace
- 子 namespace 的房间隔离、connect_callback 鉴权、disconnect_callback 清理语义不变
- 统计口径清晰：谁的业务算谁的
- 客户端对子 namespace 完全透明，无感知

## 2. 核心决策

| 维度 | 决策 |
|------|------|
| 组配置来源 | Namespace 字段扩展 `group_members` |
| 子 Ns 鉴权 | 各自独立 connect_callback |
| 客户端感知 | 完全透明，只有一个主 socket |
| 断连清理 | 联动全清，各子 ns 各自走 delAll + disconnect_callback |
| 统计口径 | 归属子 Ns |
| 房间路由 | 带前缀 `{subNs}#{room}` |
| 重连行为 | 全量重新鉴权接入，无状态 |

## 3. 整体架构

```
┌─────────────────────────────────────────────────┐
│                     Client                       │
│            (只有一个 Socket.IO 连接)               │
└────────────────────┬────────────────────────────┘
                     │ Engine.IO transport (共享)
                     │
┌────────────────────▼────────────────────────────┐
│                 Server 端                         │
│                                                   │
│  ┌──────────────────────────────────────────┐    │
│  │  /mainNs — 主 Socket (客户端可见)          │    │
│  │  ┌─────────────────────────────────────┐ │    │
│  │  │ GroupManager                        │ │    │
│  │  │  shadowSockets: Map<nspName, Socket>│ │    │
│  │  │  routeEvent(event, data) → shadow   │ │    │
│  │  │  bridgeEmit(shadow, event, data)    │ │    │
│  │  └─────────────────────────────────────┘ │    │
│  └──────────────────────────────────────────┘    │
│          │              │              │          │
│    createChild    createChild    createChild      │
│          │              │              │          │
│  ┌───────▼────┐ ┌──────▼─────┐ ┌─────▼──────┐   │
│  │ /subA      │ │ /subB      │ │ /subC      │   │
│  │ shadow     │ │ shadow     │ │ shadow     │   │
│  │ socket     │ │ socket     │ │ socket     │   │
│  │            │ │            │ │            │   │
│  │ 独立握手   │ │ 独立握手   │ │ 独立握手   │   │
│  │ 独立 rooms │ │ 独立 rooms │ │ 独立 rooms │   │
│  │ 独立统计   │ │ 独立统计   │ │ 独立统计   │   │
│  └────────────┘ └────────────┘ └────────────┘   │
└─────────────────────────────────────────────────┘
```

### 核心组件

1. **`GroupManager`**（新模块）——挂载在主 Socket 上，管理该客户端所有影子 socket 的生命周期。负责：创建/销毁影子 socket、上下行事件路由、前缀解析。

2. **影子 Socket**——现有的 `Socket` 实例，通过 `createChild(nspName)` + `nsp.add(client, query)` 创建。与普通 Socket 唯一区别是：它的 `emit` 输出被拦截，转发到主 Socket 而非直接发给客户端。

3. **数据流**：
   - **上行**（客户端 → 服务端）：主 Socket 收到带前缀的事件 → GroupManager 解析 → 路由到对应影子 Socket 处理
   - **下行**（服务端 → 客户端）：子 Ns 的 adapter 广播 → 影子 Socket 收到 → emit 被拦截 → GroupManager 通过主 Socket emit 给客户端（事件体附带 `namespace` 标识）

## 4. Namespace 配置扩展

### 4.1 Redis 存储

在现有 `nsp_s_{key}` hash 上新增字段 `group_members`，值为 JSON 数组字符串：

```
nsp_s_{mainNs}:
  key: "mainNs"
  name: "主租户"
  connect_callback: "http://biz/auth"
  disconnect_callback: "http://biz/disconnect"
  auth_passwd: "xxx"
  group_members: "[\"subA\",\"subB\",\"subC\"]"   ← 新增
  offline: "off"
```

### 4.2 约束规则

- `group_members` 中的每个成员必须是已存在的、未离线的 namespace
- 不允许嵌套：有 `group_members` 的 namespace 不能被列入另一个 namespace 的 `group_members`
- 允许为空或缺失：没有 `group_members` 的 namespace 行为不变，不触发组逻辑
- 主 namespace 不出现在自己的 `group_members` 中

### 4.3 配置变更生效

- 复用现有 Redis pub/sub 机制（`nsp_save` channel），管理 API 更新后所有节点刷新 `namespace.data` 缓存
- 变更在连接级别生效：已连接的客户端不受影响，新连接或重连时读取最新配置

### 4.4 CRUD 接口变更

- `saveFn` / `listFn` / `getFn`：增加 `group_members` 字段读写
- `delFn`：删除 namespace 时，如果它是某个组的主 ns（被其它 ns 的 `group_members` 引用），需先清空引用或拒绝删除
- 管理 API（`/api/admin/namespace/*`）：请求体中接受 `group_members` 字段

## 5. 连接流程

### 5.1 主连接建立（现有流程，不变）

```
Client ──connect──> /mainNs
                     │
                     ▼
              handshake.js
              ├─ 校验 namespace 存在、未离线
              ├─ 校验 uuid/userid/platform
              ├─ 找 indexSocket（/）继承身份
              ├─ 生成确定性 socket.id
              ├─ 冲突检测
              └─ connect_callback（如有）→ 得到 {userid, rooms}
                     │
                     ▼
              connectionListener (server.js)
              ├─ updateClientInfo
              ├─ 发送离线消息
              ├─ 自动 join user_{userid}
              ├─ join callback rooms
              └─ emit 'ok' { hostname, port, clientId }
```

### 5.2 组接入（新增流程，在 connectionListener 末尾触发）

```
connectionListener 末尾:
  │
  ├─ 读取 nspData.group_members
  ├─ 为空或缺失 → 跳过，流程结束
  │
  └─ 有 group_members → 创建 GroupManager，执行组接入:
       │
       for each memberNsp in group_members (并行 Promise.allSettled):
       │  ├─ 校验: memberNsp 存在 且 未离线 且 不在自身 group_members 中
       │  │        (不满足则跳过，记 warn 日志)
       │  │
       │  ├─ createChild('/' + memberNsp)
       │  │
       │  ├─ 构造 query:
       │  │    继承主连接的 uuid, userid, platform
       │  │    附带 __group_main = mainNspName
       │  │
       │  ├─ nsp.add(client, query)
       │  │    → handshake.js 对子 ns 独立执行:
       │  │       ├─ 校验子 ns 存在、未离线
       │  │       ├─ 找 indexSocket（同一个 / 连接的 root socket）
       │  │       ├─ 生成子 ns 的确定性 socket.id
       │  │       ├─ 冲突检测
       │  │       └─ 子 ns 的 connect_callback → {userid, rooms}
       │  │
       │  └─ shadow socket 创建成功:
       │       ├─ GroupManager.register(memberNsp, shadowSocket)
       │       ├─ 拦截 shadowSocket.emit → 转发到主 socket
       │       ├─ 自动 join 子 ns callback 返回的 rooms
       │       └─ 记 info 日志
       │
       └─ emit 'groupJoined' { members: ['subA','subB','subC'] }
```

### 5.3 关键设计点

**`__group_main` 标记**：handshake 中通过 query 参数 `__group_main` 识别影子 socket。当发现同一 Client 下已有同 namespace 的 socket 时（客户端之前手动连过该子 ns），不创建新的，把已有 socket 纳管到 GroupManager。

**并行接入**：各子 ns 的 connect_callback 是独立 HTTP 请求，并行发起（`Promise.allSettled`），一个慢或失败不影响其它。

**超时控制**：每个子 ns 的 connect_callback 复用现有超时配置。整体组接入设上限（10s），超时后已完成的部分生效，未完成的跳过。

## 6. 事件桥接

### 6.1 上行路由（客户端 → 子 Ns）

客户端通过主 socket 发出的事件，由 GroupManager 拦截并路由。

**前缀规则**：

```
room 字段值                  → 目标 namespace    → 实际 room
─────────────────────────────────────────────────────────
"room1"                      → /mainNs (默认)    → room_room1
"subA#room1"                 → /subA             → room_room1
"subB#room2"                 → /subB             → room_room2
"unknown#room3"              → 拒绝 (不在组内)
```

**路由逻辑**：

```javascript
// 改造现有事件 handler，插入路由层
socket.on('joinRoom', function(data) {
  const parsed = groupManager.parseTarget(data.room);
  if (!parsed) {
    return socket.emit('joinRoomError', { room: data.room, error: 'namespace not in group' });
  }
  performJoinRoom(parsed.targetSocket, parsed.room, data);
});
```

**需要加前缀路由的事件**：

| 事件 | 路由依据 | 说明 |
|------|---------|------|
| `joinRoom` | `data.room` 前缀 | 加入子 ns 的房间 |
| `leaveRoom` | `data.room` 前缀 | 离开子 ns 的房间 |
| `push` | `data.room` 或 `data.clientId` 前缀 | 客户端发起的推送路由到对应子 ns |
| `ackPush` | `data.__nsp` 字段 | ACK 回执路由到消息所属子 ns |

**不路由的事件**（始终在主 socket 上处理）：

- `info`、`discover`、`apns` —— 设备级操作，与 namespace 无关

### 6.2 下行转发（子 Ns → 客户端）

子 namespace 的推送走现有 adapter 广播路径到达影子 socket，emit 被拦截后转发到主 socket。

```javascript
// GroupManager.register 中:
const originalEmit = shadowSocket.emit.bind(shadowSocket);
shadowSocket.emit = function(event, ...args) {
  if (shouldForward(event)) {
    const payload = args[0];
    if (typeof payload === 'object' && payload !== null) {
      payload.__nsp = memberNspName;  // 注入 namespace 标识
    }
    return mainSocket.emit(event, ...args);
  }
  return originalEmit(event, ...args);
};
```

**需要转发的事件**：

| 事件 | 说明 |
|------|------|
| `push` | 推送消息，附带 `__nsp` 标识来源 |
| `peopleJoin` / `peopleLeave` | 房间人员变动广播（如子 ns 开启了 `activityBroadcast`） |
| `offlineMessage` | 离线消息（子 ns 的 Android 未读） |

**不转发的事件**：

| 事件 | 原因 |
|------|------|
| `ok` | 连接确认，只在主 socket 发一次 |
| `disconnect` / `error` | 内部事件 |
| `groupJoined` | 仅主 socket 发送 |

### 6.3 前缀解析函数

```javascript
parseTarget(roomStr) {
  if (!roomStr) return null;
  const idx = roomStr.indexOf('#');
  if (idx === -1) {
    return { nspName: null, room: roomStr, targetSocket: this.mainSocket };
  }
  const nspName = roomStr.substring(0, idx);
  const room = roomStr.substring(idx + 1);
  const shadow = this.shadowSockets.get(nspName);
  if (!shadow) return null;
  return { nspName, room, targetSocket: shadow };
}
```

## 7. 断连与清理

### 7.1 主 Socket 断开 → 联动全清

```
主 socket 断开
  │
  ├─ GroupManager.destroy(reason)
  │    │
  │    for each [nspName, shadowSocket] in shadowSockets:
  │    │  ├─ shadowSocket._group_destroying = true
  │    │  ├─ shadowSocket.onclose(reason)
  │    │  │    ├─ leaveAll() → adapter.delAll()
  │    │  │    ├─ disconnect_callback (子ns的)
  │    │  │    └─ namespace.remove(shadowSocket)
  │    │  └─ 从 ns.connected 中移除
  │    │
  │    ├─ shadowSockets.clear()
  │    └─ groupManager 引用置空
  │
  ├─ 主 socket 自身的 leaveAll() → adapter.delAll()
  │    └─ 主 ns 的 disconnect_callback
  │
  └─ namespace.remove(mainSocket)
```

### 7.2 防止递归和重复清理

| 风险 | 防护 |
|------|------|
| 影子 socket onclose 触发 Client.disconnect 导致主 socket 被连带断开 | 影子 socket 设置 `_group_destroying = true`，Client 层检测到后跳过级联断开 |
| 主 socket 的 `onclose` 被重复触发 | 现有 Socket.IO 已有 `this.connected` 检查，不会重复 |
| 影子 socket 的 disconnect_callback HTTP 失败阻塞其它清理 | 每个影子 socket 的清理独立 try-catch，一个失败不阻塞其它 |

### 7.3 子 Namespace 运行时离线

```
子 ns offline 事件 (home-adapter offlineListener)
  │
  ├─ 影子 socket 在子 ns 中收到 force_disconnect
  │    ├─ delAll (从子 ns 的房间中清理)
  │    ├─ disconnect_callback 触发
  │    └─ GroupManager.unregister(nspName)
  │
  ├─ 主 socket 不受影响
  ├─ 其它子 ns 的影子 socket 不受影响
  └─ mainSocket.emit('groupLeft', { member: nspName, reason: 'offline' })
```

### 7.4 主 Namespace 离线

主 ns offline → 主 socket force_disconnect → GroupManager.destroy → 联动全清。

### 7.5 group_members 配置变更（连接期间）

已连接的客户端不受影响。配置变更只在下次连接/重连时生效。不做运行时的动态增删影子 socket。

## 8. 推送路由与统计

### 8.1 REST API 推送（现有路径，无需改动）

```
POST /api/auth/push   (Basic auth: subA_key:subA_passwd)
  → push.js → 写入 Redis → pub/sub home_broadcast_/subA
  → home-adapter 广播到 subA 的所有 socket
  → 影子 socket 收到 → emit 拦截 → 主 socket 转发给客户端
  → 客户端收到 { event: 'push', data: {..., __nsp: 'subA'} }
```

推送路径完全不需要改动。影子 socket 是 subA 的真实成员，adapter 自然广播到它。

### 8.2 客户端发起的推送

```javascript
// 客户端:
socket.emit('push', { room: 'subA#room1', msg: { title: 'hello' } });
// 服务端路由到 subA 的影子 socket 执行 push → 计入 subA 统计
```

### 8.3 ACK 回执路由

```javascript
// 客户端 ack:
socket.emit('ackPush', { msgId: 'xxx', __nsp: 'subA' });
// 服务端路由到 subA 的影子 socket → 更新 subA 的 ack 统计
```

### 8.4 统计口径（零改动）

| 统计项 | 归属 | 原因 |
|--------|------|------|
| `clientCount` / `userCount` (子 ns) | 子 ns | 影子 socket 是子 ns 真实成员 |
| `clientCount` (主 ns) | 主 ns | 只有直连主 ns 的 socket |
| `roomCount` (子 ns) | 子 ns | 影子 socket join 的房间属于子 ns |
| `msgCount` (推送) | 目标 ns | push API 用哪个 ns 的 auth 就算哪个 |
| `ackCount` | 消息所属 ns | ACK 路由到对应子 ns 处理 |
| `connect` / `disconnect` 次数 | 各自 ns | 各 socket 的 onclose 独立触发 |

report-online API 不需要改动，它读 Redis 数据，影子 socket 的 Redis 数据和普通 socket 一致。

## 9. 边界情况与错误处理

### 9.1 组接入阶段异常

| 场景 | 处理 |
|------|------|
| 子 ns 不存在 | 跳过，warn 日志 |
| 子 ns 已离线 | 跳过，warn 日志 |
| 子 ns 自身有 `group_members`（嵌套） | 跳过，error 日志 |
| 子 ns 的 connect_callback 超时 | 跳过，warn 日志 |
| 子 ns 的 connect_callback 拒绝 | 跳过，warn 日志 |
| socket.id 冲突 | 跳过，现有冲突检测生效 |
| 所有子 ns 全部失败 | 主连接仍成功，`groupJoined` members 为空数组 |
| `group_members` 有重复值 | 去重后处理，warn 日志 |

### 9.2 运行时异常

| 场景 | 处理 |
|------|------|
| 影子 socket delAll Redis 异常 | try-catch 隔离，依赖 `clearLegacyClientFn` 兜底 |
| disconnect_callback HTTP 失败 | warn 日志，不阻塞其它清理 |
| 主 socket emit 失败 | 转发时 catch，丢弃消息，onclose 马上走全清 |
| 客户端发送不在组内的 ns 前缀 | emit error 事件通知客户端 |
| 客户端事件格式错误 | 现有校验兜底 |

### 9.3 与现有功能的兼容性

| 现有功能 | 影响 |
|---------|------|
| 普通连接（无 group_members） | 无影响 |
| 客户端手动连子 ns | 无影响 |
| namespace CRUD API | 新增 group_members 字段读写 |
| clearRealtimeDataFn | 无影响 |
| clearLegacyClientFn | 无影响 |
| 跨节点广播 | 无影响 |
| 房间 transfer API | 无影响 |
| APNs 配置 | 无影响 |
| discover 地理搜索 | 无影响 |

## 10. 日志规范

```
[INFO]  group:created    mainNsp=/mainNs clientId=xxx members=[subA,subB,subC]
[INFO]  group:joined     mainNsp=/mainNs memberNsp=/subA clientId=xxx
[WARN]  group:skipped    mainNsp=/mainNs memberNsp=/subC reason="connect_callback rejected"
[INFO]  group:destroyed  mainNsp=/mainNs clientId=xxx reason="transport close" members_destroyed=3
[WARN]  group:route_fail mainNsp=/mainNs event=joinRoom room="unknown#room1" reason="namespace not in group"
```

## 11. 涉及的文件变更

| 文件 | 变更类型 | 说明 |
|------|---------|------|
| `src/socket/group-manager.js` | 新增 | GroupManager 类 |
| `src/socket/server.js` | 修改 | connectionListener 末尾触发组接入，事件 handler 加路由层 |
| `src/socket/handshake.js` | 修改 | 识别 `__group_main` 标记 |
| `src/socket/socket-io/client.js` | 修改 | `_group_destroying` 防级联断开 |
| `src/base/namespace.js` | 修改 | `group_members` 字段 CRUD |
| `src/logic/server.js` | 修改 | namespace 管理 API 接受 group_members |
| `src/config/index.js` | 修改 | 新增 `group_join_timeout` 配置项（默认 10s） |
