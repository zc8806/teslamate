# states 表深度分析

> 覆盖范围：表设计 → 状态机逻辑 → 状态转换时机 → 休眠检测 → MQTT 发布 → 前端展示 → API 控制  
> 生成日期：2026-04-20

---

## 目录

1. [表定位与职责](#1-表定位与职责)
2. [完整字段设计](#2-完整字段设计)
3. [枚举类型：states_status](#3-枚举类型states_status)
4. [数据库约束设计](#4-数据库约束设计)
5. [运行时状态机 vs 数据库状态](#5-运行时状态机-vs-数据库状态)
6. [精确的状态转换条件](#6-精确的状态转换条件)
7. [休眠检测：八重检查机制](#7-休眠检测八重检查机制)
8. [空闲计时与自动休眠](#8-空闲计时与自动休眠)
9. [离线重连与指数退避](#9-离线重连与指数退避)
10. [离线行程超时处理](#10-离线行程超时处理)
11. [Log 模块状态函数详解](#11-log-模块状态函数详解)
12. [Streaming API 与状态管理的交互](#12-streaming-api-与状态管理的交互)
13. [日志暂停/恢复 API](#13-日志暂停恢复-api)
14. [MQTT 发布集成](#14-mqtt-发布集成)
15. [前端 UI 展示](#15-前端-ui-展示)
16. [Grafana 仪表盘查询](#16-grafana-仪表盘查询)
17. [完整状态转换示例](#17-完整状态转换示例)
18. [完整数据流图](#18-完整数据流图)
19. [核心 SQL 查询分析](#19-核心-sql-查询分析)
20. [轮询间隔配置](#20-轮询间隔配置)
21. [数据量估算](#21-数据量估算)
22. [Schema 演进历史](#22-schema-演进历史)
23. [边缘情况与错误处理](#23-边缘情况与错误处理)
24. [设计总结](#24-设计总结)

---

## 1. 表定位与职责

`states` 表是 TeslaMate 中**唯一**负责记录车辆连接状态历史的表。它回答的核心问题是：

> **这辆车在任意时刻是联网的、断网的，还是在休眠？**

与其他大表的对比：

| 表 | 记录的是什么 | 量级 |
|----|-------------|------|
| `positions` | 车辆物理状态（位置、速度、电量） | 百万级/年 |
| `charges` | 充电过程采样数据 | 十万级/年 |
| `states` | 连接状态切换日志 | **千级/年**（量级最小，但写入最频繁） |

`states` 的特殊性在于：
- **写入极其频繁**：每次状态切换（联网/断网/休眠）都写一条，每天可能切换 10–30 次
- **查询高度集中**：99% 的查询都是"查当前状态"（单行读取）
- **约束最严格**：数据库层强制同一时刻只有一个活跃状态
- **时序完整性要求高**：任何间隔或重叠都意味着数据异常

---

## 2. 完整字段设计

**Schema 文件：** `lib/teslamate/log/state.ex`

| 字段 | 类型 | 约束 | 设计说明 |
|------|------|------|----------|
| `id` | integer | PK，自增 | 主键 |
| `state` | states_status ENUM | NOT NULL | 状态值（仅三种：online/offline/asleep） |
| `start_date` | utc_datetime_usec | NOT NULL | 状态开始时间，微秒精度 |
| `end_date` | utc_datetime_usec | NULL | 状态结束时间，**NULL 表示当前活跃状态** |
| `car_id` | smallint | FK → cars，NOT NULL，on_delete: delete_all | 所属车辆 |
| `inserted_at` | utc_datetime_usec | NOT NULL | Ecto 自动维护的数据库写入时间 |
| `updated_at` | utc_datetime_usec | NOT NULL | 记录更新时间 |

> **`end_date = NULL` 的语义**：这是整个状态系统的核心设计——`end_date IS NULL` 代表"当前仍处于此状态"。所有查询当前状态的操作都通过 `WHERE end_date IS NULL` 来定位，而不是使用额外的"is_current"标志字段。

---

## 3. 枚举类型：states_status

```sql
CREATE TYPE states_status AS ENUM ('online', 'offline', 'asleep');
```

**三种状态的精确含义：**

### 3.1 online（在线）

| 维度 | 说明 |
|------|------|
| **定义** | 车辆与 Tesla 服务器保持连接，TeslaMate 可正常获取数据 |
| **来源** | Tesla API 返回 `vehicle.state == "online"` |
| **包含场景** | 行驶中、充电中、空调运行中、用户在车内、APP 唤醒后 |
| **不包含** | 行驶/充电状态不在 `states` 表中单独记录（仅在 MQTT/UI 层区分） |
| **轮询频率** | 默认 60 秒（`POLLING_ONLINE_INTERVAL`） |
| **数据完整性** | 此状态下 `positions` 表有定期写入（空闲每 5 分钟一条） |

### 3.2 offline（离线）

| 维度 | 说明 |
|------|------|
| **定义** | 车辆失去网络连接，API 无法获取数据 |
| **来源** | Tesla API 返回 `vehicle.state == "offline"` |
| **典型原因** | 进入地下停车场、WiFi 断开、蜂窝信号弱 |
| **与 asleep 的区别** | 车辆未进入省电模式，仍在"醒着"但无网络 |
| **轮询频率** | 30 秒（`POLLING_ASLEEP_INTERVAL`，与 asleep 共用） |
| **危险性** | 行驶中离线超过 15 分钟会触发行程强制关闭 |

### 3.3 asleep（休眠）

| 维度 | 说明 |
|------|------|
| **定义** | 车辆进入低功耗待机模式，主动停止响应 API |
| **来源** | Tesla API 返回 `vehicle.state == "asleep"` |
| **典型原因** | 停车熄火后一段时间无活动，Tesla 自动进入 |
| **与 offline 的区别** | 是主动的省电行为，而非网络故障 |
| **轮询频率** | 30 秒（指数退避，最大也是 30 秒） |
| **唤醒** | TeslaMate 不会主动唤醒车辆（避免消耗电池） |

---

## 4. 数据库约束设计

### 4.1 唯一活跃状态约束（最关键）

```sql
-- 创建于迁移 20190821143938_add_constraints.exs
CREATE UNIQUE INDEX states_car_id__end_date_IS_NULL_index
  ON states (car_id, (end_date IS NULL))
  WHERE end_date IS NULL;
```

**这个约束的精妙之处：**

这是一个**部分唯一索引**（Partial Unique Index）。`WHERE end_date IS NULL` 限制了索引只包含活跃状态行，对已关闭的历史状态（end_date 非空）没有约束。

效果：
```
✅ 允许：一辆车有 1000 条历史状态（end_date 各不同）
✅ 允许：一辆车有 1 条活跃状态（end_date IS NULL）
❌ 拒绝：一辆车有 2 条 end_date IS NULL 的记录
```

违反此约束时，Ecto Changeset 返回的错误信息：
```
"the current state must first be completed"
```

### 4.2 时序有效性约束

```sql
ALTER TABLE states ADD CONSTRAINT positive_duration
  CHECK (end_date >= start_date);
```

防止结束时间早于开始时间，维护时序一致性。

### 4.3 外键级联

```sql
FOREIGN KEY (car_id) REFERENCES cars(id) ON DELETE CASCADE
```

删除车辆时，该车辆的所有状态记录同步删除。

---

## 5. 运行时状态机 vs 数据库状态

这是理解 `states` 表的关键：**运行时状态比数据库状态更丰富**。

**代码位置：** `lib/teslamate/vehicles/vehicle.ex`

### 5.1 运行时状态（GenStateMachine 内部）

Vehicle 模块是一个 `GenStateMachine`，其内部状态有 9 种：

```
:start                              初始化/过渡状态
:online                             联网空闲
{:driving, status, drive}           行驶中
  status: :available                  API 可用
  status: {:unavailable, count}       API 暂时不可用
  status: {:offline, vehicle_data}    行驶中断线
{:charging, charging_process}       充电中
{:updating, update}                 固件更新中
{:offline, interval}                离线（含退避间隔）
{:asleep, interval}                 休眠（含退避间隔）
{:suspended, prev_state}            用户手动暂停日志
```

### 5.2 映射到 states 表的只有三种

```
运行时状态                      → states 表记录
─────────────────────────────────────────────────
:start                         → （不写入，过渡态）
:online                        → state = 'online'
{:driving, ...}                → state = 'online'（不单独记录）
{:charging, ...}               → state = 'online'（不单独记录）
{:updating, ...}               → state = 'online'（不单独记录）
{:offline, ...}                → state = 'offline'
{:asleep, ...}                 → state = 'asleep'
{:suspended, ...}              → （不写入，前一状态保持）
```

**设计含义：**
- `states` 表只关心"连接性"，不关心车辆在做什么
- 行驶、充电、更新都是在 `online` 状态之上的应用层状态
- `suspended`（手动暂停）不改变 DB 状态，只停止数据采集
- MQTT 和 UI 展示的 "driving"/"charging"/"updating" 状态来自运行时，不来自 `states` 表

---

## 6. 精确的状态转换条件

**代码位置：** `lib/teslamate/vehicles/vehicle.ex`

### 6.1 初始化阶段（`:start` 状态）

TeslaMate 启动时，每辆车的 Vehicle 进程从 `:start` 状态开始：

```elixir
# 获取 Tesla API 返回的车辆状态
case vehicle.state do
  "online"  → 转换到 :online
  "offline" → 转换到 {:offline, @asleep_interval}
  "asleep"  → 转换到 {:asleep, @asleep_interval}
end
```

**触发条件（`vehicle.state` 字段）：** 来自 Tesla REST API 的 `/vehicles` 端点，在调用 `vehicle_data` 之前先查询基础状态。

### 6.2 → online 转换

```
触发：Tesla API 返回 vehicle.state == "online"
      + 成功获取完整 vehicle_data（drive_state, charge_state, climate_state, vehicle_config）

操作：
  1. Log.start_state(car, :online, date: vehicle.drive_state.timestamp)
  2. insert_position（插入当前位置）
  3. find_geofence（确定是否在围栏内）
  4. 若 use_streaming_api = true → 启动 WebSocket 流
  5. 状态机转换到 :online
```

### 6.3 → offline 转换

```
触发路径A（直接检测）：Tesla API 返回 vehicle.state == "offline"
触发路径B（行驶中断线）：{:driving} 状态下 API 连续不可达 15 分钟

操作：
  1. Log.start_state(car, :offline)
  2. 断开 WebSocket 流（如有）
  3. 状态机转换到 {:offline, @asleep_interval}（30 秒）
  4. 启动指数退避轮询
```

### 6.4 → asleep 转换

```
触发路径A（直接检测）：Tesla API 返回 vehicle.state == "asleep"
触发路径B（手动暂停后车辆自然进入）：suspended 状态下 API 返回 asleep

操作：
  1. Log.start_state(car, :asleep)
  2. 断开 WebSocket 流（如有）
  3. 状态机转换到 {:asleep, @asleep_interval}（30 秒）
  4. 启动低频轮询（等车辆醒来）
```

### 6.5 offline/asleep → online（唤醒检测）

```
触发：{:offline/_asleep} 状态下轮询返回 vehicle.state == "online"

操作：
  1. 状态机先转回 :start
  2. 从 :start 转到 :online（见 6.2）
  3. 对比唤醒前后续航（检测是否发生离线充电，见第10节）
```

### 6.6 offline ↔ asleep 相互转换

```
触发：原本是 offline，新一次轮询返回 asleep（或反之）

操作：
  1. 转回 :start 重新评估
  2. 调用 Log.start_state 更新数据库状态
  3. 新状态的 start_date = 上一状态的 end_date（保持连续性）
```

---

## 7. 休眠检测：八重检查机制

**代码位置：** `lib/teslamate/vehicles/vehicle.ex`，函数 `can_fall_asleep/1`

在车辆自动进入暂停（`:suspended`）或 TeslaMate 判断是否允许休眠时，需通过以下**全部 8 项检查**：

| 检查项 | API 字段 | 失败时错误码 | 说明 |
|--------|---------|-------------|------|
| 1 无用户在车内 | `vehicle_state.is_user_present == false` | `:user_present` | 有人坐车内不休眠 |
| 2 未在预热 | `climate_state.is_preconditioning == false` | `:preconditioning` | 出发前预热中不休眠 |
| 3 非宠物模式 | `climate_state.climate_keeper_mode != "dog"` | `:dogmode` | Dog Mode 运行中不休眠 |
| 4 哨兵模式关闭 | `vehicle_state.sentry_mode == false` | `:sentry_mode` | 哨兵监控中不休眠 |
| 5 固件无下载中 | `update.download_perc >= 100` | `:downloading_update` | OTA 下载中不休眠 |
| 6 所有门关闭 | `vehicle_state.df/dr/pf/pr == 0` | `:doors_open` | 任意门开着不休眠 |
| 7 引擎盖/后备箱关闭 | `vehicle_state.ft/rt == 0` | `:trunk_open` | 前仓/后备箱开着不休眠 |
| 8 车辆已上锁（可选） | `vehicle_state.locked == true` | `:unlocked` | 仅当 `req_not_unlocked = true` 时检查 |
| 9 无功率消耗 | `drive_state.power <= 0` | `:power_usage` | 有耗电设备运行中不休眠 |

**检查逻辑：**
```elixir
def can_fall_asleep(vehicle, car_settings) do
  checks = [
    {vehicle.vehicle_state.is_user_present,         :user_present},
    {vehicle.climate_state.is_preconditioning,       :preconditioning},
    {vehicle.climate_state.climate_keeper_mode == "dog", :dogmode},
    {vehicle.vehicle_state.sentry_mode,              :sentry_mode},
    {download_in_progress?(vehicle),                 :downloading_update},
    {any_door_open?(vehicle),                        :doors_open},
    {trunk_open?(vehicle),                           :trunk_open},
    {car_settings.req_not_unlocked &&
      not vehicle.vehicle_state.locked,              :unlocked},
    {vehicle.drive_state.power > 0,                  :power_usage}
  ]

  case Enum.find(checks, fn {cond, _} -> cond end) do
    nil           -> :ok             # 全部通过
    {_, reason}   -> {:error, reason} # 第一个失败项
  end
end
```

**API 错误响应映射（`PUT /api/car/:id/logging/suspend`）：**

| 错误码 | HTTP 状态 | 用户提示 |
|--------|-----------|---------|
| `:vehicle_not_parked` | 412 | 车辆正在行驶 |
| `:charging_in_progress` | 412 | 正在充电 |
| `:update_in_progress` | 412 | 固件更新中 |
| `:unlocked` | 412 | 车辆未上锁 |
| `:doors_open` | 412 | 车门未关闭 |
| `:sentry_mode` | 412 | 哨兵模式运行中 |
| `:preconditioning` | 412 | 空调预热中 |
| `:timeout` | 412 | 请求超时 |

---

## 8. 空闲计时与自动休眠

### 8.1 空闲判断机制

**代码位置：** `lib/teslamate/vehicles/vehicle.ex`

`last_used` 时间戳在以下事件发生时**重置**（认为车辆有活动）：

- 行程开始（`shift_state` 变为 D/N/R）
- 充电开始
- `drive_state.power > 0`（有功率消耗）
- `vehicle_state.is_user_present = true`
- Streaming API 收到有效数据
- 用户调用 Resume Logging API

### 8.2 自动暂停条件

```
经过 suspend_after_idle_min 分钟无活动
        ↓
检查 can_fall_asleep()（8 重检查）
        ↓
全部通过 → 插入最后一条 position → 转到 {:suspended, :online}
任意失败 → 继续等待，记录失败原因到日志
```

**`suspend_after_idle_min` 的值：**

| 模式 | 默认值 | 配置项 |
|------|--------|--------|
| 使用 Streaming API | 3 分钟 | 固定（流式数据本身已是实时监控） |
| 不使用 Streaming | 15 分钟 | `car_settings.suspend_after_idle_min` |

### 8.3 暂停持续时长

```
suspend_min 分钟后，:suspended 状态超时
        ↓
重新轮询 Tesla API，检查车辆是否仍空闲
        ↓
  仍空闲 → 再次暂停 suspend_min 分钟
  有活动 → 退出 suspended，回到 :online
  Tesla 返回 asleep → 写入 states(state='asleep')
```

**`suspend_min` 的值：**

| 模式 | 默认值 |
|------|--------|
| 使用 Streaming API | 30 分钟 |
| 不使用 Streaming | 取决于车型（12–21 分钟） |

---

## 9. 离线重连与指数退避

**代码位置：** `lib/teslamate/vehicles/vehicle.ex`

当车辆进入 `offline` 或 `asleep` 状态后，TeslaMate 使用**有上限的指数退避策略**轮询：

```elixir
def handle_event(:state_timeout, :fetch, {state, interval}, _data)
    when state in [:offline, :asleep] do

  case fetch_state(data) do
    {:ok, ^state} ->
      # 状态未变：间隔翻倍（但不超过上限）
      next_interval = min(interval * 2, asleep_interval())
      {:keep_state, data, [{:state_timeout, next_interval, :fetch}]}

    {:ok, new_state} ->
      # 状态已变：转到新状态
      {:next_state, :start, data}
  end
end
```

**退避序列示例（初始 30 秒，上限 30 秒）：**

```
第1次轮询：30 秒后
第2次轮询：30 秒后（min(60, 30) = 30）
第3次轮询：30 秒后
...
（实际上 30 秒就是上限，所以不会真正指数增长）
```

> **设计说明**：TeslaMate 的退避上限（30 秒）相对较小，是为了快速响应车辆唤醒。若上限设为 5 分钟，则车辆唤醒后可能需要等待近 5 分钟才被发现，导致错过行程开始的数据。

**轮询不唤醒车辆：** TeslaMate 查询的是 `GET /vehicles`（基础列表端点），这个调用不会唤醒休眠中的 Tesla；而 `GET /vehicles/{id}/vehicle_data` 会唤醒，因此休眠中的车不调用后者。

---

## 10. 离线行程超时处理

**代码位置：** `lib/teslamate/vehicles/vehicle.ex`，常量 `@drive_timeout_min = 15`

### 10.1 触发条件

车辆在行驶状态中断线（进入地下、穿越隧道等），超过 **15 分钟**仍无法恢复连接：

```
{:driving, {:offline, vehicle_data}, drive} 状态
      ↓ 15 分钟超时
drive_timeout_handler()
      ↓
强制关闭行程（close_drive），标记为"网络中断结束"
      ↓
转换到 {:offline, @asleep_interval} 状态
      ↓
DB：states 表写入 offline 状态
```

### 10.2 重连后的充电检测

车辆重新上线后，对比断线前后的续航：

```elixir
range_before = data.last_position.rated_battery_range_km
range_after  = current_vehicle.charge_state.rated_battery_range_km
range_gain   = range_after - range_before
offline_min  = DateTime.diff(now, data.offline_since, :minute)

if offline_min >= 5 and range_gain >= 5.0 do
  # 认为离线期间发生了充电
  create_offline_charging_session(...)
end
```

---

## 11. Log 模块状态函数详解

**代码位置：** `lib/teslamate/log.ex`

### 11.1 `start_state/3`（最核心）

```elixir
def start_state(%Car{} = car, state, opts \\ []) when not is_nil(state) do
  now = Keyword.get(opts, :date) || DateTime.utc_now()

  case get_current_state(car) do
    # 情形1：已经是目标状态 → 幂等返回
    %State{state: ^state} = s ->
      {:ok, s}

    # 情形2：有其他活跃状态 → 事务性切换
    %State{} = s ->
      Repo.transaction(fn ->
        close_state(s, now)     # UPDATE states SET end_date = now WHERE id = s.id
        create_state(car, %{state: state, start_date: now})  # INSERT new state
      end)

    # 情形3：无活跃状态（首次或异常恢复）→ 直接创建
    nil ->
      create_state(car, %{state: state, start_date: now})
  end
end
```

**幂等性设计**：若车辆已经是目标状态（如网络抖动导致同一状态被请求两次），函数直接返回现有记录，不创建重复行。这避免了高频状态检测带来的数据冗余。

**事务性切换**：关闭旧状态和创建新状态在同一个数据库事务内完成，确保不存在"状态真空期"（两条记录之间没有覆盖的时间段）。

### 11.2 `get_current_state/1`

```elixir
def get_current_state(%Car{id: id}) do
  State
  |> where([s], s.car_id == ^id and is_nil(s.end_date))
  |> Repo.one()  # 数据库约束保证最多一条结果
end
```

利用唯一约束，`Repo.one()` 要么返回一条记录，要么返回 `nil`，绝不会返回多条。

### 11.3 `complete_current_state/1`

```elixir
def complete_current_state(%Car{} = car) do
  # 找到最近一条已关闭的状态
  last_state = get_last_closed_state(car)

  case get_current_state(car) do
    %State{} = s ->
      # 用下一条状态的开始时间作为结束时间（如有）
      # 否则用 start_date + 1 秒
      end_date = last_state && last_state.start_date || 
                 DateTime.add(s.start_date, 1, :second)
      close_state(s, end_date)

    nil ->
      {:ok, nil}
  end
end
```

主要用于数据导入完成后收尾，确保最后一条活跃状态被正确关闭。

### 11.4 `get_earliest_state/1`

```elixir
def get_earliest_state(%Car{id: id}) do
  State
  |> where([s], s.car_id == ^id)
  |> order_by([s], asc: s.start_date)
  |> limit(1)
  |> Repo.one()
end
```

用于确定车辆数据的起始时间，在 Grafana 时间范围选择和数据导入进度显示中使用。

---

## 12. Streaming API 与状态管理的交互

**代码位置：** `lib/tesla_api/stream.ex`、`lib/teslamate/vehicles/vehicle.ex`

### 12.1 Streaming API 启动时机

```
检测到 vehicle.state == "online"
        ↓
car_settings.use_streaming_api == true
        ↓
TeslaApi.Stream.start_link(auth, vehicle_id)
建立 WebSocket 连接：
  wss://streaming.vn.teslamotors.com/streaming/
  （中国区：wss://streaming.vn.cloud.tesla.cn/streaming/）
```

### 12.2 Streaming 数据对状态的影响

流式数据本身不直接写入 `states` 表，但影响状态管理行为：

```
接收到流数据 %Stream.Data{shift_state: "D"}
      ↓
Vehicle 状态机检测到行驶开始
      ↓
运行时状态变为 {:driving, :available, drive}
      ↓
states 表：不变（仍记录为 online）
MQTT：state 字段变为 "driving"
UI：显示 "driving"
```

### 12.3 Streaming 断开对状态的影响

```
WebSocket 断开（超时/错误/服务器断开）
        ↓
连续断开次数 > 10 次
        ↓
日志记录警告，暂时停用 Streaming
        ↓
切换到纯 REST API 轮询模式
        ↓
states 表：不变（连接性由 REST API 决定）
```

---

## 13. 日志暂停/恢复 API

### 13.1 暂停日志

**端点：** `PUT /api/car/:id/logging/suspend`  
**代码位置：** `lib/teslamate_web/controllers/car_controller.ex`

**完整处理流程：**

```
收到 HTTP PUT 请求
        ↓
CarController.suspend_logging/2
  → Vehicles.suspend_logging(car_id)
  → Vehicle 进程接收 :suspend 消息

Vehicle 进程处理：
  case 当前状态 do
    {:offline, _} / {:asleep, _} / {:suspended, _} →
      # 已经安全，直接返回 :ok（幂等）

    {:driving, ...} →
      # 正在行驶，拒绝
      {:error, :vehicle_not_parked}

    {:charging, ...} →
      # 正在充电，拒绝
      {:error, :charging_in_progress}

    {:updating, ...} →
      # 固件更新，拒绝
      {:error, :update_in_progress}

    :online →
      # 在线但空闲：执行严格检查
      1. 调用 Tesla API 获取最新状态（strict 模式）
      2. 执行 can_fall_asleep() 9 重检查
      3. 全部通过 → 插入最后一条 position
                  → 状态机转到 {:suspended, :online}
                  → states 表不变（suspended 不写 DB）
                  → MQTT: state = "suspended"
                  → 返回 :ok
      4. 任意失败 → 返回 {:error, reason}
  end

HTTP 响应：
  :ok → 204 No Content
  {:error, reason} → 412 Precondition Failed + reason
```

### 13.2 恢复日志

**端点：** `PUT /api/car/:id/logging/resume`  
**代码位置：** `lib/teslamate_web/controllers/car_controller.ex`

```
收到 HTTP PUT 请求
        ↓
CarController.resume_logging/2
  → Vehicles.resume_logging(car_id)（始终返回 :ok）
  → Vehicle 进程接收 :resume 消息

Vehicle 进程处理：
  case 当前状态 do
    {:suspended, prev_state} →
      # 从暂停中恢复
      1. 状态机转回 prev_state
      2. 广播 summary（MQTT: state 变为 "online"）
      3. 调度 1 秒后立即拉取数据（快速检测是否有变化）

    {:offline, _} / {:asleep, _} →
      # 离线/休眠中恢复：期待即将唤醒
      1. 更新 last_used 时间戳
      2. 将轮询间隔降到 1 秒（积极等待）
      3. 日志: "Expecting imminent wakeup"

    _ →
      # 其他状态：仅更新 last_used
      :ok
  end

HTTP 响应：始终 204 No Content
```

> **设计差异**：Suspend 有前提条件检查（可能失败），Resume 始终成功——这与"停止采集需要安全保障，恢复采集无风险"的原则一致。

---

## 14. MQTT 发布集成

**代码位置：** `lib/teslamate/mqtt/pubsub/vehicle_subscriber.ex`

### 14.1 状态变化到 MQTT 的完整路径

```
Log.start_state() 写入 DB
        ↓
Vehicle 状态机更新内部 summary
        ↓
Phoenix PubSub 广播 VehicleSummary
        ↓
Mqtt.VehicleSubscriber 接收
        ↓
发布到 MQTT Topic：
  teslamate/cars/{car_id}/state
  teslamate/cars/{car_id}/since   （当前状态开始时间）
  teslamate/cars/{car_id}/healthy （是否正常运行）
```

### 14.2 state 字段的所有可能发布值

| 运行时状态 | MQTT 发布值 |
|-----------|------------|
| `:online` | `"online"` |
| `{:driving, ...}` | `"driving"` |
| `{:charging, ...}` | `"charging"` |
| `{:updating, ...}` | `"updating"` |
| `{:suspended, ...}` | `"suspended"` |
| `{:offline, ...}` | `"offline"` |
| `{:asleep, ...}` | `"asleep"` |
| `:unavailable` | `"unavailable"` |

> **MQTT 值比 DB 值更丰富**：DB 只存 3 种，MQTT 发布 8 种——因为 MQTT 反映的是运行时状态（含 driving/charging 等），DB 只记录连接性。

### 14.3 充电状态相关 MQTT Topic 完整列表

```
teslamate/cars/{id}/state              → "online"/"offline"/"asleep"/"driving"...
teslamate/cars/{id}/since              → "2024-04-20T10:30:00Z"（当前状态开始时间）
teslamate/cars/{id}/healthy            → "true"（不保留，每次连接后重发）
teslamate/cars/{id}/plugged_in         → "false"
teslamate/cars/{id}/battery_level      → "78"
...（其他 50+ 字段）
```

**消息属性：**
- QoS Level 1（至少一次）
- Retained = true（state、since 等关键字段）
- healthy = **false** for Retained（重连时重置为 false，然后立即更新为 true）

---

## 15. 前端 UI 展示

### 15.1 仪表盘状态显示（CarLive.Summary）

**代码位置：** `lib/teslamate_web/live/car_live/summary.ex`

**状态显示文本（多语言）：**

```elixir
defp translate_state(:start),       do: ""
defp translate_state(:driving),     do: gettext("driving")
defp translate_state(:charging),    do: gettext("charging")
defp translate_state(:updating),    do: gettext("updating")
defp translate_state(:suspended),   do: gettext("falling asleep")
defp translate_state(:online),      do: gettext("online")
defp translate_state(:offline),     do: gettext("offline")
defp translate_state(:asleep),      do: gettext("asleep")
defp translate_state(:unavailable), do: gettext("unavailable")
```

### 15.2 状态持续时间计时

仪表盘显示"当前状态已持续多久"，通过以下机制实现：

```
LiveView 挂载时：
  1. 读取当前 VehicleSummary（含 state.start_date）
  2. 计算 now - start_date = duration
  3. 显示 "online for 2h 15m"

之后每秒：
  Process.send_after(self(), :update_duration, 1000)
  → handle_info(:update_duration, ...)
  → 重新计算 duration
  → LiveView diff 更新（只更新时间数字，不刷新整页）
```

### 15.3 实时状态更新路径

```
Log.start_state() 写入 DB（状态切换）
        ↓
Vehicle 广播 VehicleSummary（PubSub）
        ↓
CarLive.Summary 进程接收（handle_info）
        ↓
assigns.summary 更新
        ↓
LiveView diff → WebSocket → 浏览器
（仅更新状态标签的 DOM 节点，无页面刷新）
```

---

## 16. Grafana 仪表盘查询

**仪表盘文件：** `grafana/dashboards/states.json`

### 16.1 状态时间轴（核心面板）

```sql
SELECT
  car_id,
  state,
  start_date,
  COALESCE(end_date, NOW()) AS end_date,
  EXTRACT(EPOCH FROM (COALESCE(end_date, NOW()) - start_date)) / 3600
    AS duration_hours
FROM states
WHERE car_id = $car_id
  AND start_date >= $__timeFrom()
  AND COALESCE(end_date, NOW()) <= $__timeTo()
ORDER BY start_date ASC
```

### 16.2 当前状态持续时长

```sql
SELECT
  state,
  start_date,
  EXTRACT(EPOCH FROM (NOW() - start_date)) / 60 AS minutes_in_state
FROM states
WHERE car_id = $car_id AND end_date IS NULL
```

### 16.3 状态分布统计

```sql
SELECT
  state,
  count(*) AS count,
  sum(EXTRACT(EPOCH FROM (COALESCE(end_date, NOW()) - start_date)) / 3600)
    AS total_hours,
  avg(EXTRACT(EPOCH FROM (COALESCE(end_date, NOW()) - start_date)) / 60)
    AS avg_duration_min
FROM states
WHERE car_id = $car_id
  AND start_date >= NOW() - INTERVAL '30 days'
GROUP BY state
```

### 16.4 在线率分析

```sql
SELECT
  date_trunc('day', start_date) AS day,
  sum(CASE WHEN state = 'online'
      THEN EXTRACT(EPOCH FROM (COALESCE(end_date, NOW()) - start_date)) / 3600
      ELSE 0 END) AS online_hours,
  sum(CASE WHEN state = 'asleep'
      THEN EXTRACT(EPOCH FROM (COALESCE(end_date, NOW()) - start_date)) / 3600
      ELSE 0 END) AS asleep_hours
FROM states
WHERE car_id = $car_id
GROUP BY 1
ORDER BY 1
```

---

## 17. 完整状态转换示例

**场景：一天的典型生命周期**

```
07:00:00  车主开门上车（Tesla 自动唤醒）
          API 返回 vehicle.state = "online"
          ─────────────────────────────
          DB INSERT: states(state='online', start='07:00:00', end=NULL)
          MQTT: state = "online"
          UI: 显示 "online"

07:05:00  挂 D 档出发
          运行时状态: {:driving, :available, drive}
          ─────────────────────────────
          DB: states 不变（仍是 online 那条记录）
          MQTT: state = "driving"
          UI: 显示 "driving"

07:35:00  到达公司，挂 P 档
          运行时状态: :online
          ─────────────────────────────
          DB: states 不变
          MQTT: state = "online"
          UI: 显示 "online"

07:50:00  空闲 15 分钟 + 通过 8 重检查
          运行时状态: {:suspended, :online}
          ─────────────────────────────
          DB: states 不变（suspended 不写 DB）
          MQTT: state = "suspended"
          UI: 显示 "falling asleep"

08:20:00  suspended 30 分钟超时，重新轮询
          Tesla 返回 vehicle.state = "asleep"
          ─────────────────────────────
          DB UPDATE: states SET end='08:20:00' WHERE end IS NULL
          DB INSERT: states(state='asleep', start='08:20:00', end=NULL)
          MQTT: state = "asleep"
          UI: 显示 "asleep"

17:30:00  车主手机 APP 打开车门
          Tesla 返回 vehicle.state = "online"
          ─────────────────────────────
          DB UPDATE: states SET end='17:30:00' WHERE end IS NULL
          DB INSERT: states(state='online', start='17:30:00', end=NULL)
          MQTT: state = "online"
          UI: 显示 "online"

17:45:00  挂 D 档回家
          DB: states 不变
          MQTT: state = "driving"

18:15:00  到家，在停车场网络中断（offline）
          ─────────────────────────────
          DB UPDATE: states SET end='18:15:00' WHERE end IS NULL
          DB INSERT: states(state='offline', start='18:15:00', end=NULL)
          MQTT: state = "offline"

18:16:00  重新有信号，API 返回 online
          ─────────────────────────────
          DB UPDATE: states SET end='18:16:00' WHERE end IS NULL
          DB INSERT: states(state='online', start='18:16:00', end=NULL)
          MQTT: state = "online"

23:00:00  Tesla 自然进入休眠
          ─────────────────────────────
          DB UPDATE: states SET end='23:00:00' WHERE end IS NULL
          DB INSERT: states(state='asleep', start='23:00:00', end=NULL)

当天结果：states 表新增 7 条记录
```

---

## 18. 完整数据流图

```
┌─────────────────────────────────────────────────────────────────┐
│                       Tesla Cloud API                           │
│   GET /vehicles → vehicle.state: "online"/"offline"/"asleep"   │
│   GET /vehicle_data → drive_state, climate_state, vehicle_state │
└──────────────────────────┬──────────────────────────────────────┘
                           │ 轮询（30s~60s 或 Streaming 实时）
                           ▼
         ┌──────────────────────────────────────────┐
         │       Vehicle GenStateMachine            │
         │   lib/teslamate/vehicles/vehicle.ex      │
         │                                          │
         │   状态机：start/online/driving/          │
         │           charging/updating/             │
         │           offline/asleep/suspended       │
         └──────────────────┬───────────────────────┘
                            │ 状态切换时
                            ▼
                   Log.start_state/3
                            │
              ┌─────────────┴──────────────────┐
              │      事务性操作                 │
              │  1. UPDATE states               │
              │     SET end_date = now          │
              │     WHERE end_date IS NULL      │
              │  2. INSERT INTO states          │
              │     (state, start_date, car_id) │
              └─────────────┬──────────────────┘
                            │
       ┌────────────────────┼────────────────────────┐
       │                    │                        │
       ▼                    ▼                        ▼
 states 表            PubSub 广播             轮询调度器
 （DB 持久化）        VehicleSummary          调整下次轮询间隔
                           │                （online:60s
       ┌────────────────────┼──────────────  offline/asleep:30s
       │                    │                driving:2.5s）
       ▼                    ▼
  Grafana 查询        MQTT Publisher
  时间轴展示          state Topic
  在线率分析          since Topic
                      healthy Topic
                           │
                      CarLive.Summary
                      浏览器实时更新
                           │
                      Car API 响应
                      /logging/suspend
                      /logging/resume
```

---

## 19. 核心 SQL 查询分析

### 19.1 查询当前活跃状态（最高频，毫秒级）

```sql
SELECT id, car_id, state, start_date, end_date
FROM states
WHERE car_id = $1 AND end_date IS NULL
LIMIT 1
-- 利用部分唯一索引，O(1) 查找
```

### 19.2 切换状态（事务内执行）

```sql
BEGIN;

-- 关闭当前活跃状态
UPDATE states
SET end_date = $1, updated_at = NOW()
WHERE id = $2;

-- 创建新状态
INSERT INTO states (car_id, state, start_date, end_date, inserted_at, updated_at)
VALUES ($1, $2, $3, NULL, NOW(), NOW())
RETURNING *;

COMMIT;
```

### 19.3 幂等检查（切换前）

```sql
SELECT state FROM states
WHERE car_id = $1 AND end_date IS NULL
-- 若结果 state = 目标状态 → 直接返回，不执行切换
```

### 19.4 补全导入数据的末状态

```sql
-- 找最后一条已关闭的状态
SELECT * FROM states
WHERE car_id = $1 AND end_date IS NOT NULL
ORDER BY start_date DESC
LIMIT 1;

-- 用其 start_date 作为当前活跃状态的 end_date
UPDATE states
SET end_date = $end_date
WHERE car_id = $1 AND end_date IS NULL;
```

### 19.5 最早状态查询

```sql
SELECT * FROM states
WHERE car_id = $1
ORDER BY start_date ASC
LIMIT 1;
-- 用于确定数据起始时间
```

---

## 20. 轮询间隔配置

轮询间隔通过环境变量配置，单位均为毫秒：

| 环境变量 | 默认值 | 对应状态 |
|----------|--------|---------|
| `POLLING_ASLEEP_INTERVAL` | 30,000ms（30s） | asleep、offline |
| `POLLING_ONLINE_INTERVAL` | 60,000ms（60s） | online 空闲 |
| `POLLING_DRIVING_INTERVAL` | 2,500ms（2.5s） | driving |
| `POLLING_CHARGING_INTERVAL` | 5,000ms（5s） | charging |
| `POLLING_DEFAULT_INTERVAL` | 15,000ms（15s） | 默认过渡 |
| `POLLING_MINIMUM_INTERVAL` | 0ms | 最小间隔下限 |

**动态间隔逻辑：**

```elixir
def determine_interval(car, vehicle) do
  cond do
    # 哨兵模式开启：更频繁检查
    vehicle.vehicle_state.sentry_mode -> online_interval()

    # 设置了最小间隔
    interval = minimum_interval() -> interval

    # 默认
    true -> online_interval()
  end
end
```

---

## 21. 数据量估算

### 21.1 单车年度 states 估算

| 场景 | 每天状态切换次数 | 年度行数 |
|------|----------------|----------|
| 轻度使用（上下班通勤） | 8–12 次/天 | 2,920–4,380 |
| 正常使用 | 12–20 次/天 | 4,380–7,300 |
| 重度使用（长途/多次充电） | 20–30 次/天 | 7,300–10,950 |

典型值：**约 5,000–8,000 行/年/车**

### 21.2 存储空间

每条 states 记录约 **50–80 字节**（字段极少）。

| 时间跨度 | 行数 | 存储 |
|----------|------|------|
| 1 年 | ~6,000 | < 1 MB |
| 5 年 | ~30,000 | ~2 MB |
| 10 年 | ~60,000 | ~5 MB |

`states` 是所有表中**存储最小**的表，但写入频率（状态切换次数/天）在所有表中是最高的之一（仅次于 positions 和 charges 的采样写入）。

### 21.3 与 positions 的时序关系

```
每次 states 切换（约 10 次/天）
对应 positions 的某个采样点（约 1,800 次/天）
比例 ≈ 1:180

即每 180 条 position 记录，对应约 1 次状态切换
```

---

## 22. Schema 演进历史

| 迁移版本 | 变更内容 |
|----------|----------|
| 20190330000000 | 初始建表，enum type `states_status`（online/offline/asleep），基础字段 |
| 20190821143938 | 添加唯一约束 `(car_id, end_date IS NULL) WHERE end_date IS NULL` |
| 20190821143939 | 添加 CHECK 约束 `positive_duration`（end_date >= start_date） |
| 20200203120000 | 外键级联行为调整（cars 删除时 cascade delete states） |

**枚举值从未扩展**：`online`/`offline`/`asleep` 三个值自 2019 年初次发布至今从未更改——这体现了 Tesla 车辆连接性本质上只有三种状态的简洁性。

---

## 23. 边缘情况与错误处理

### 23.1 旧数据保护

```elixir
# 比较 fetch 时间戳与上次响应时间戳
if DateTime.compare(vehicle.drive_state.timestamp, data.last_response) == :lt do
  # 新数据比上次更旧（网络乱序或重试），丢弃
  Logger.warn("Stale data received, ignoring")
  {:keep_state_and_data, []}
end
```

防止网络乱序导致状态倒退（如：offline → online → offline 中的第二条 offline 晚于 online 到达）。

### 23.2 唯一约束违反

```
尝试插入第二条 end_date IS NULL 记录
        ↓
PostgreSQL 抛出 unique_violation
        ↓
Ecto 翻译为 changeset 错误
        ↓
错误信息："the current state must first be completed"
        ↓
Vehicle 进程捕获错误，回退操作，记录日志
        ↓
尝试修复：调用 complete_current_state 后重试
```

### 23.3 导入模式的特殊处理

历史数据导入时：
- `date` 参数从 CSV 行的时间戳获取（而非 `DateTime.utc_now()`）
- 状态按时间顺序重放，`start_state/3` 的 `opts: [date: timestamp]` 覆盖当前时间
- 导入完成后调用 `complete_current_state` 关闭最后一条活跃状态

### 23.4 数据恢复

若因 bug 导致两条 online 记录同时活跃（约束被绕过的极端情况），`start_state` 的幂等逻辑会在下次正常状态写入时自动修复。

---

## 24. 设计总结

| 设计决策 | 原因 |
|----------|------|
| 枚举只有 3 个值（online/offline/asleep） | Tesla 车辆的网络连接性本质上只有这三种状态，"行驶/充电"是应用层概念 |
| `end_date IS NULL` 表示活跃，不用 `is_active` 字段 | 避免更新活跃状态时需要同时维护两个字段；NULL 语义天然表示"尚未结束" |
| 部分唯一索引而非全表唯一 | 历史记录无约束（多条相同 state 合法），只对"当前"（NULL end_date）做唯一限制 |
| `start_state` 幂等设计 | 高频检测下可能重复触发，幂等避免数据冗余和事务冲突 |
| 事务性切换（close + create 原子） | 防止状态"真空期"（时间段无状态覆盖），维护历史完整性 |
| `suspended` 不写 DB | 暂停是 TeslaMate 的内部控制状态，不是车辆的实际网络状态 |
| DB 仅记录 3 种，MQTT/UI 发布 8 种 | 分离"存储语义"与"展示语义"：DB 管历史，MQTT 管实时控制 |
| 轮询间隔通过环境变量配置 | 不同网络环境和使用习惯需要不同的轮询策略，硬编码无法满足 |
| 唤醒检测用续航差值（≥5 km） | 避免主动调用 vehicle_data 唤醒休眠中的车辆（会消耗电量并阻止自然休眠） |
| 行驶离线 15 分钟强制关闭行程 | 平衡数据完整性（不留永远未关闭的行程）与容忍短暂网络中断 |

---

*本文档由 Claude Code 深度分析源码生成，覆盖 states 表的完整技术链路。*  
*参考文件：`lib/teslamate/log/state.ex`、`lib/teslamate/log.ex`、`lib/teslamate/vehicles/vehicle.ex`、`lib/teslamate/mqtt/pubsub/vehicle_subscriber.ex`、`lib/teslamate_web/controllers/car_controller.ex`、`lib/teslamate_web/live/car_live/summary.ex`、`priv/repo/migrations/`*
