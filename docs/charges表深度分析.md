# charges 表深度分析

> 覆盖范围：表设计 → 充电会话生命周期 → 数据采集 → 能量计算 → 费用计算 → MQTT 发布 → 前端展示  
> 关联表：`charging_processes`（充电会话聚合表）  
> 生成日期：2026-04-20

---

## 目录

1. [表定位与职责划分](#1-表定位与职责划分)
2. [charges 完整字段设计](#2-charges-完整字段设计)
3. [charging_processes 完整字段设计](#3-charging_processes-完整字段设计)
4. [数据库索引设计](#4-数据库索引设计)
5. [Schema 演进历史](#5-schema-演进历史)
6. [数据来源：Tesla API charge_state 结构](#6-数据来源tesla-api-charge_state-结构)
7. [充电会话生命周期](#7-充电会话生命周期)
8. [精确的插入时机](#8-精确的插入时机)
9. [采样频率动态调整机制](#9-采样频率动态调整机制)
10. [离线充电的逆向检测](#10-离线充电的逆向检测)
11. [能量计算：两套体系](#11-能量计算两套体系)
12. [充电费用计算框架](#12-充电费用计算框架)
13. [会话关闭与聚合计算](#13-会话关闭与聚合计算)
14. [相位检测与修正算法](#14-相位检测与修正算法)
15. [MQTT 发布集成](#15-mqtt-发布集成)
16. [前端 UI 展示](#16-前端-ui-展示)
17. [Grafana 仪表盘查询](#17-grafana-仪表盘查询)
18. [历史数据导入（Import 模块）](#18-历史数据导入import-模块)
19. [完整数据流图](#19-完整数据流图)
20. [核心 SQL 查询分析](#20-核心-sql-查询分析)
21. [数据量估算](#21-数据量估算)
22. [设计总结](#22-设计总结)

---

## 1. 表定位与职责划分

`charges` 与 `charging_processes` 是一对紧密协作的表，分工清晰：

| 表 | 角色 | 类比 |
|----|------|------|
| `charges` | **原始采样表**，充电过程中每隔 5–20 秒一条快照 | 心电图的每一个采样点 |
| `charging_processes` | **会话聚合表**，一次完整充电过程一条记录，字段全部由 charges 计算得出 | 体检报告 |

与 `positions/drives` 的对称关系：

```
positions    ←→  charges           （原始高频数据）
drives       ←→  charging_processes（聚合摘要数据）
```

**表间量级对比：**

```
charges              ████████████████████  十万级/年
charging_processes   ███                   千级/年（百倍压缩）
```

`charges` 的数据**不能**从 `charging_processes` 还原——原始的逐秒功率曲线、电压变化、电流波动只存在于 `charges` 中，这是 Grafana 充电曲线图的唯一数据源。

---

## 2. charges 完整字段设计

**Schema 文件：** `lib/teslamate/log/charge.ex`

### 2.1 主键与时间

| 字段 | 类型 | 约束 | 设计说明 |
|------|------|------|----------|
| `id` | integer | PK，自增 | 行级主键 |
| `date` | utc_datetime_usec | NOT NULL，INDEX | **Tesla 设备时间戳**（非数据库写入时间），微秒精度 |
| `inserted_at` | utc_datetime_usec | NOT NULL | Ecto 自动维护的数据库写入时间 |
| `updated_at` | utc_datetime_usec | NOT NULL | 记录更新时间 |

### 2.2 电池状态

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `battery_level` | smallint | NULL | 当前电量百分比（0–100%） |
| `usable_battery_level` | smallint | NULL | 可用电量百分比（低温下低于 battery_level，保留电量不计入） |
| `ideal_battery_range_km` | numeric(6,2) | NOT NULL，read_after_write | 当前理想续航里程（英里 → km 转换后存储） |
| `rated_battery_range_km` | numeric(6,2) | NULL，read_after_write | 当前 EPA 标准续航里程 |

> **`ideal_battery_range_km` 为 NOT NULL 的原因**：这是充电会话聚合计算（`close_charging_process`）中判断有效记录的过滤条件，同时也是 start/end 续航计算的数据来源，不允许为空。

### 2.3 充电器硬件参数

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `charger_power` | smallint | NOT NULL | 当前充电功率（kW），**能量计算的核心字段**，Tesla 直接上报 |
| `charger_actual_current` | smallint | NULL | 实际充电电流（安培，A） |
| `charger_voltage` | smallint | NULL | 充电电压（伏特，V） |
| `charger_phases` | smallint | NULL，默认 1 | 充电相数（1 相交流 / 3 相交流），直流快充时为 NULL |
| `charger_pilot_current` | smallint | NULL | 导引信号电流（A），表示充电桩允许的最大电流 |

> **`charger_phases` 默认为 1 的含义**：大多数家用充电桩是单相交流，Tesla 在中国市场的随车线也是单相。三相工业充电和超级充电桩等情况下此字段会有正确值。

### 2.4 充电桩识别信息

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `conn_charge_cable` | string | NULL | 充电线缆接口类型（如 "SAE J1772"、"IEC 62196 T2"） |
| `fast_charger_present` | boolean | NULL | 是否连接直流快充桩（DC Fast Charger） |
| `fast_charger_brand` | string | NULL | 快充品牌（如 "Tesla"、"ABB"） |
| `fast_charger_type` | string | NULL | 快充协议类型（如 "MagicDock"、"CCS"、"CHAdeMO"） |

> **费用计算的关键字段**：`fast_charger_brand = "Tesla"` + `fast_charger_type` 用于识别超级充电，结合车辆的 `free_supercharging` 设置判断是否免费。

### 2.5 热管理数据

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `battery_heater` | boolean | NULL | 车辆是否安装电池加热系统（硬件能力） |
| `battery_heater_on` | boolean | NULL | 电池加热器当前是否运行（低温预热） |
| `battery_heater_no_power` | boolean | NULL | 电池加热器是否因功率限制无法运行 |
| `not_enough_power_to_heat` | boolean | NULL | Tesla 报告电力不足以维持加热 |
| `outside_temp` | numeric(4,1) | NULL，read_after_write | 车外环境温度（对充电效率分析至关重要） |

> **热管理字段的分析价值**：将 `battery_heater_on` 与 `charger_power`、`charge_energy_added` 关联分析，可以定量测算低温下电池预热消耗的额外电量，即"充电效率损失"。

### 2.6 能量计量

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `charge_energy_added` | numeric(8,2) | NOT NULL，read_after_write | **累计增加电量（kWh）**，自本次充电开始的累计值，每条记录单调递增 |

> **设计关键**：`charge_energy_added` 是**累计值**而非增量值。完整充电会话的实际充电量 = `最后一条记录的 charge_energy_added` − `第一条记录的 charge_energy_added`。这与 Tesla API 的上报方式完全一致。

### 2.7 外键

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `charging_process_id` | integer | FK → charging_processes，NOT NULL，INDEX，on_delete: delete_all | 所属充电会话，级联删除 |

---

## 3. charging_processes 完整字段设计

**Schema 文件：** `lib/teslamate/log/charging_process.ex`

`charging_processes` 的所有数值字段均由对 `charges` 表的聚合计算填充，而非实时写入。

### 3.1 会话时间

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `start_date` | utc_datetime_usec | NOT NULL | 充电开始时间（创建会话时写入） |
| `end_date` | utc_datetime_usec | NULL | 充电结束时间（会话关闭时写入） |
| `duration_min` | smallint | NULL | 充电总时长（分钟），由 charges 记录计算 |

### 3.2 电量变化

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `start_battery_level` | smallint | NULL | 充电开始时电量百分比 |
| `end_battery_level` | smallint | NULL | 充电结束时电量百分比 |
| `start_ideal_range_km` | numeric(6,2) | NULL，read_after_write | 充电前理想续航（km） |
| `end_ideal_range_km` | numeric(6,2) | NULL，read_after_write | 充电后理想续航（km） |
| `start_rated_range_km` | numeric(6,2) | NULL，read_after_write | 充电前 EPA 续航（km） |
| `end_rated_range_km` | numeric(6,2) | NULL，read_after_write | 充电后 EPA 续航（km） |

### 3.3 能量数据

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `charge_energy_added` | numeric(8,2) | NULL，read_after_write | **电池侧增加电量（kWh）**，来自 Tesla 传感器，表示真正充入电池的电量 |
| `charge_energy_used` | numeric(8,2) | NULL，read_after_write | **电网侧消耗电量（kWh）**，TeslaMate 自行计算，通常高于 added，差值即充电损耗 |

> **两个能量字段的本质区别**：`added` 是电池收到的能量（DC 侧），`used` 是从电网取走的能量（AC 侧）。差值代表车载充电模块的转换损耗，一般为 5–15%。费用计算取两者最大值。

### 3.4 环境与成本

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `outside_temp_avg` | numeric(4,1) | NULL，read_after_write | 充电期间平均车外温度，影响充电效率分析 |
| `cost` | decimal(6,2) | NULL，read_after_write | 本次充电费用（根据地理围栏计费规则自动计算，可手动修改） |

### 3.5 位置关联

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `car_id` | smallint | FK → cars，NOT NULL，INDEX，on_delete: delete_all | 所属车辆 |
| `position_id` | integer | FK → positions，NULL，INDEX | 充电桩 GPS 位置（充电开始时插入的 position 记录） |
| `address_id` | integer | FK → addresses，NULL，INDEX | 充电桩地址（OpenStreetMap 反向地理编码） |
| `geofence_id` | integer | FK → geofences，NULL，INDEX | 所在地理围栏（用于匹配计费规则） |

---

## 4. 数据库索引设计

```sql
-- charges 表
CREATE INDEX charges_charging_process_id_index
ON charges (charging_process_id);        -- 按会话查询所有采样点

CREATE INDEX charges_date_index
ON charges (date);                       -- 时序查询

-- charging_processes 表
CREATE INDEX charging_processes_car_id_index
ON charging_processes (car_id);          -- 按车辆查历史充电

CREATE INDEX charging_processes_address_id_index
ON charging_processes (address_id);      -- 按地址统计充电成本

CREATE INDEX charging_processes_geofence_id_index
ON charging_processes (geofence_id);     -- 按围栏统计充电成本

CREATE INDEX charging_processes_position_id_index
ON charging_processes (position_id);     -- 关联地理位置
```

**索引策略说明：**

`charges` 表最常见的查询模式是 `WHERE charging_process_id = ?`（读取某次充电的所有采样点），因此 `charging_process_id` 索引是最核心的访问路径。

与 `positions` 表使用 BRIN 不同，`charges` 的 `charging_process_id` 字段是**随机分布的外键**（不同会话交替写入），不具备顺序特性，因此使用标准 BTREE 索引更合适。

---

## 5. Schema 演进历史

| 迁移版本 | 变更内容 | 设计意图 |
|----------|----------|----------|
| 20190330200000 | 初始建表（基础字段 + float 类型） | MVP 版本，快速上线 |
| 20191017003836 | 新增 `charge_energy_used`、`charge_energy_used_confidence` | 引入电网侧能量计算体系 |
| 20191026185642 | **数据迁移**：批量计算所有历史会话的 `charge_energy_used` | 为存量数据补充新字段 |
| 20191117042320 | 新增 `charging_processes.cost`（decimal 类型） | 引入充电费用追踪 |
| 20200116190926 | 新增 `usable_battery_level` | 支持低温可用电量分析 |
| 20200203180529 | 新增地理围栏计费规则（`cost_per_kwh`）、`car_settings.free_supercharging` | 实现基于位置的自动计费 |
| 20200212001245 | `cost_per_unit` 精度提升至 numeric(6,4) | 支持更细粒度的电价（如 0.1234 元/kWh） |
| 20200502101422 | `billing_type` 枚举（`per_kwh` / `per_minute`）、`session_fee` 字段 | 支持按时计费（停车充电场景） |

**关键演进节点：**

> **2019-10 的能量双轨设计**：引入 `charge_energy_used`（电网侧）与保留 Tesla 原生的 `charge_energy_added`（电池侧），两套数字并存。这一决策为后续精确成本计算奠定了基础，也允许用户自行分析充电损耗率。

> **2020-02 的地理计费**：将充电费用与地理围栏绑定，同一辆车在家（便宜的家用电价）和在超级充电站（Tesla 按 kWh 计费）可以用不同规则自动计算成本，无需用户手动输入。

---

## 6. 数据来源：Tesla API charge_state 结构

Tesla REST API 返回的 `charge_state` 对象（与 charges 字段的映射关系）：

```
vehicle_data.charge_state
├── timestamp                    → charges.date (ms 时间戳 → DateTime)
├── battery_level                → charges.battery_level
├── usable_battery_level         → charges.usable_battery_level
├── charge_energy_added          → charges.charge_energy_added（累计 kWh）
├── charger_actual_current       → charges.charger_actual_current（A）
├── charger_phases               → charges.charger_phases（1 or 3）
├── charger_pilot_current        → charges.charger_pilot_current（A）
├── charger_power                → charges.charger_power（kW）
├── charger_voltage              → charges.charger_voltage（V）
├── conn_charge_cable            → charges.conn_charge_cable
├── fast_charger_present         → charges.fast_charger_present
├── fast_charger_brand           → charges.fast_charger_brand
├── fast_charger_type            → charges.fast_charger_type
├── ideal_battery_range          → charges.ideal_battery_range_km（英里 → km）
├── battery_range                → charges.rated_battery_range_km（英里 → km）
├── battery_heater_on            → charges.battery_heater_on
├── not_enough_power_to_heat     → charges.not_enough_power_to_heat
└── charging_state               → 充电状态判断（"Charging"/"Stopped"/"Disconnected"...）

vehicle_data.climate_state
├── outside_temp                 → charges.outside_temp
├── battery_heater               → charges.battery_heater
└── battery_heater_no_power      → charges.battery_heater_no_power
```

**`charging_state` 的所有可能值：**

| 值 | 含义 | TeslaMate 行为 |
|----|------|----------------|
| `"Charging"` | 正在充电 | 持续采样，写入 charges |
| `"Starting"` | 充电初始化中 | 创建 charging_process，开始采样 |
| `"Stopped"` | 充电已停止（线未拔） | 结束会话，close_charging_process |
| `"Complete"` | 充电完成（满电） | 结束会话 |
| `"Disconnected"` | 充电线已拔出 | 结束会话 |
| `"NoPower"` | 无法获得电力 | 不创建会话 |

---

## 7. 充电会话生命周期

### 7.1 三个阶段总览

```
阶段一：START_CHARGING_PROCESS
  检测到 charging_state = "Starting" / "Charging"
  → 创建 charging_processes 记录（start_date, car_id, position_id, address_id, geofence_id）
  → 插入第一条 charges 记录

阶段二：INSERT_CHARGE（循环）
  每隔 5–20 秒（根据充电功率动态调整）
  → 插入一条 charges 记录（所有实时字段）

阶段三：COMPLETE_CHARGING_PROCESS
  检测到 charging_state ≠ "Charging" / "Starting"
  → 对 charges 做窗口函数聚合
  → 计算 charge_energy_used（电网侧能量）
  → 执行相位检测与修正
  → 计算充电费用
  → 更新 charging_processes 记录（end_date, 所有聚合字段）
```

### 7.2 阶段一详解：创建充电会话

**代码位置：** `lib/teslamate/log.ex`，函数 `start_charging_process/2`

```elixir
def start_charging_process(%Car{id: car_id}, position_attrs, opts \\ []) do
  skip_address = Keyword.get(opts, :skip_geocoding, false)

  # 步骤1：插入充电位置（position 记录）
  {:ok, position} = insert_position(%Car{id: car_id}, position_attrs)

  # 步骤2：反向地理编码（异步查询 OpenStreetMap）
  address = unless skip_address do
    Locations.find_address(position)  # 可能失败，失败则 address_id = nil
  end

  # 步骤3：查找地理围栏（用于费用计算）
  geofence = Locations.find_geofence(position)  # 在圆形范围内的地理围栏

  # 步骤4：创建 charging_processes 记录
  %ChargingProcess{}
  |> ChargingProcess.changeset(%{
    start_date:  DateTime.utc_now(),
    car_id:      car_id,
    position_id: position.id,
    address_id:  address && address.id,
    geofence_id: geofence && geofence.id
  })
  |> Repo.insert()
end
```

**关键设计：充电位置在会话开始时确定，不随后续采样更新**。即使车辆在充电过程中被移动（极少数情况），充电地点仍记录为插枪时的位置。

### 7.3 阶段二详解：周期性采样

**代码位置：** `lib/teslamate/vehicles/vehicle.ex`，函数 `insert_charge/3`

```elixir
def handle_event(:state_timeout, :fetch, {:charging, cproc}, data) do
  with {:ok, vehicle} <- fetch_vehicle_data(data) do
    case vehicle.charge_state.charging_state do
      state when state in ["Charging", "Starting"] ->
        # 继续充电：插入新采样点
        {:ok, _charge} = Log.insert_charge(cproc, vehicle, data)
        next_interval = determine_charging_interval(vehicle.charge_state.charger_power)
        {:keep_state, data, [{:state_timeout, next_interval, :fetch}]}

      _other_state ->
        # 充电停止：关闭会话
        {:ok, _cproc} = Log.complete_charging_process(cproc.id)
        {:next_state, :online, data}
    end
  end
end
```

### 7.4 阶段三详解：关闭会话

**代码位置：** `lib/teslamate/log.ex`，函数 `complete_charging_process/1`

```
1. 窗口函数聚合 charges 表 → 获得起止时间、电量、续航、温度等
2. 计算 charge_energy_used（逐区间积分法）
3. 相位检测与修正（判断 1 相还是 3 相交流充电）
4. 费用计算（根据地理围栏规则）
5. UPDATE charging_processes SET all_calculated_fields WHERE id = ?
```

---

## 8. 精确的插入时机

| 触发场景 | 对应表 | 触发条件 | 备注 |
|----------|--------|----------|------|
| 检测到充电开始 | charging_processes + charges（第1条） | `charging_state` = "Starting"/"Charging" | 先建会话，再插第一条采样 |
| 充电中周期采样 | charges | 距上次采样超过动态间隔 | 间隔 5–20s，随功率变化 |
| 充电停止 | charges（最后1条） + charging_processes（更新） | `charging_state` 变为非充电状态 | 最后一条采样后触发聚合 |
| 充电完成（满电） | 同上 | `charging_state` = "Complete" | 同上 |
| 充电线拔出 | 同上 | `charging_state` = "Disconnected" | 同上 |
| 离线充电检测 | charging_processes + charges（仅2条） | 离线 ≥5 分钟 且 续航增加 ≥5 km | 见第 10 节 |
| 历史数据导入 | charges + charging_processes | CSV 文件中 charging_state = "Charging" 行 | 与实时路径共用同一套逻辑 |

---

## 9. 采样频率动态调整机制

**代码位置：** `lib/teslamate/vehicles/vehicle.ex`，函数 `determine_charging_interval/1`

充电采样不是固定频率，而是根据当前充电功率动态调整：

| 充电功率 | 采样间隔 | 典型场景 |
|----------|----------|----------|
| ≥ 50 kW | **5 秒** | 超级充电（最高频，功率变化快） |
| 20–50 kW | **10 秒** | 大功率交流充电（11 kW / 22 kW 三相） |
| 5–20 kW | **15 秒** | 普通交流充电（7 kW 单相） |
| < 5 kW | **20 秒** | 慢充/电流限制状态 |
| 0 kW | **30 秒** | 充电暂停但线未拔（如满电保持） |

**设计意图**：超级充电的功率曲线在前 10 分钟内变化剧烈（从低功率爬升到峰值，再随电量增加而降低），需要高频采样才能绘制出准确的功率曲线；而慢充过程功率几乎恒定，低频采样已足够。

---

## 10. 离线充电的逆向检测

**代码位置：** `lib/teslamate/vehicles/vehicle.ex`

当车辆在行驶状态中断联（如进入地下停车场）并重新上线时，TeslaMate 会检测是否发生了离线充电：

```elixir
def handle_offline_drive_timeout(data) do
  # 车辆重新上线后，对比离线前后的续航
  range_before = data.last_position.rated_battery_range_km
  range_after  = current_vehicle.charge_state.rated_battery_range_km
  range_gain   = range_after - range_before

  offline_duration_minutes = DateTime.diff(now, data.offline_since, :minute)

  cond do
    offline_duration_minutes >= 5 and range_gain >= 5.0 ->
      # 触发离线充电会话创建
      create_offline_charging_session(data, current_vehicle)

    true ->
      # 仅仅是网络中断，不创建充电记录
      :ok
  end
end

defp create_offline_charging_session(data, current_vehicle) do
  # 使用离线前的状态作为充电开始
  start_attrs = extract_charge_attrs(data.last_vehicle_state)
  # 使用重新上线后的状态作为充电结束
  end_attrs   = extract_charge_attrs(current_vehicle)

  {:ok, cproc} = Log.start_charging_process(car, start_position_attrs)
  Log.insert_charge(cproc, start_attrs)  # 仅插入两条
  Log.insert_charge(cproc, end_attrs)
  Log.complete_charging_process(cproc.id)
end
```

**检测阈值：**
- 离线时长 ≥ **5 分钟**（排除短暂信号丢失）
- 续航增加 ≥ **5 km**（排除传感器噪声）

**限制**：离线充电会话只有**两条** charges 记录（开始+结束），没有中间过程数据，因此无法绘制充电曲线，功率也只能用差值估算。

---

## 11. 能量计算：两套体系

### 11.1 charge_energy_added（Tesla 电池侧）

**来源**：直接来自 Tesla 车载电池管理系统（BMS）  
**含义**：本次充电实际进入电池的电量（DC 侧）  
**计算方式**：
```
会话总充电量 = 最后一条 charges.charge_energy_added
             - 第一条 charges.charge_energy_added
```
> 每条 charges 记录存储的是**累计值**（自本次插枪后的累计），会话结束时取首尾差值。

**特殊情况处理：**
```elixir
# 如果最后一条为 0（Tesla 在充电结束时可能重置计数器）
# 则使用整个会话的最大值
charge_energy_added = 
  coalesce(nullif(last_value(charge_energy_added), 0),
           max(charge_energy_added))
  - first_value(charge_energy_added)
```

### 11.2 charge_energy_used（TeslaMate 电网侧）

**含义**：从电网（墙壁插座）实际取用的电量（AC 侧）  
**计算方式**：对每两条相邻 charges 记录之间的区间做积分

```
对于每两条相邻记录（record_n, record_{n+1}）：
  时间间隔 Δt = date_{n+1} - date_n（秒）

  if charger_phases IS NULL:
    # 直流快充：直接用功率
    E_interval = charger_power_n(kW) × Δt / 3600

  else:
    # 交流充电：用三要素计算
    phases = determine_phases(charger_phases)  # 见第14节
    E_interval = (charger_actual_current × charger_voltage × phases / 1000)
                 × Δt / 3600

  if E_interval >= 0:
    total_energy_used += E_interval
  # 负值区间（数据异常）丢弃，不累加
```

**为什么 AC 计算的值通常比 DC 值高 5–15%？**

```
电网（AC）→ [车载充电模块] → 电池（DC）
                ↑
           转换损耗（热量）
           + 充电控制器损耗
           + 低温时额外的 battery_heater 消耗
```

### 11.3 两个能量值的用途对比

| 维度 | charge_energy_added | charge_energy_used |
|------|--------------------|--------------------|
| 来源 | Tesla BMS 直报 | TeslaMate 积分计算 |
| 度量位置 | 电池入口（DC） | 电网出口（AC） |
| 典型值（1 次充电） | 50 kWh | 55–58 kWh |
| 费用计算 | 参考值 | 主要计算基础 |
| 分析用途 | 电池健康、续航分析 | 实际用电账单、充电效率 |
| 可信度 | 高（BMS 直接测量） | 中等（依赖电压电流精度） |

---

## 12. 充电费用计算框架

**代码位置：** `lib/teslamate/log.ex`，函数 `put_cost/1`

### 12.1 计算优先级（四种情形）

```
情形1：Tesla 超级充电 + 车辆有免费超充权益
  条件：fast_charger_type LIKE "Tesla%" AND car_settings.free_supercharging = true
  费用：0.00（免费）

情形2：有地理围栏 + 按度电计费
  条件：geofence.billing_type = :per_kwh AND geofence.cost_per_unit IS NOT NULL
  费用：(geofence.session_fee OR 0)
       + geofence.cost_per_unit × max(charge_energy_used, charge_energy_added)

情形3：有地理围栏 + 按时间计费
  条件：geofence.billing_type = :per_minute AND geofence.cost_per_unit IS NOT NULL
  费用：(geofence.session_fee OR 0)
       + geofence.cost_per_unit × duration_min

情形4：无地理围栏 / 地理围栏无计费规则
  费用：NULL（未知，需用户手动录入）
```

### 12.2 费用计算的能量选择逻辑

按度电计费时，使用 `max(charge_energy_used, charge_energy_added)`：

```elixir
max_energy = Enum.max([
  charging_process.charge_energy_used || 0,
  charging_process.charge_energy_added || 0
])
cost = geofence.session_fee + geofence.cost_per_unit * max_energy
```

**取最大值的原因**：电网实际消耗（AC 侧）通常高于电池收到的电量（DC 侧）。从用户和充电运营商角度来看，电费应按电网侧计量，但 Tesla 的 `charge_energy_added` 经过 BMS 精确测量更可靠。取两者最大值是一种稳健估算，既不低估也不会因计算误差大幅高估。

### 12.3 地理围栏计费配置示例

| 场景 | billing_type | cost_per_unit | session_fee | 费用计算 |
|------|-------------|---------------|-------------|----------|
| 家用电（国内） | per_kwh | 0.5500 | NULL | 0.55 × kWh |
| 特来电商业桩 | per_kwh | 1.2000 | 0.50 | 0.5 + 1.2 × kWh |
| 停车场充电 | per_minute | 0.1000 | NULL | 0.1 × 分钟数 |
| Tesla 超充（免费车） | — | — | — | 0（特殊处理） |

### 12.4 手动费用录入（UI）

当计算结果为 NULL 或用户认为不准确时，可通过 Web UI 手动录入：

**路由：** `GET /charge-cost/:id`  
**LiveView：** `lib/teslamate_web/live/charge_live/cost.ex`

界面提供的功能：
- 直接输入费用金额
- 修改地理围栏关联（重新触发自动计算）
- 查看详细充电数据供核对

---

## 13. 会话关闭与聚合计算

**代码位置：** `lib/teslamate/log.ex`，函数 `complete_charging_process/1`

### 13.1 聚合查询（窗口函数）

```sql
WITH type AS (
  -- 取整个会话中最常出现的充电器类型
  SELECT mode() WITHIN GROUP (ORDER BY fast_charger_type) AS fast_charger_type
  FROM charges
  WHERE charging_process_id = $1 AND charger_power > 0
)
SELECT
  first_value(date)                   OVER w AS start_date,
  last_value(date)                    OVER w AS end_date,
  first_value(battery_level)          OVER w AS start_battery_level,
  last_value(battery_level)           OVER w AS end_battery_level,
  first_value(ideal_battery_range_km) OVER w AS start_ideal_range_km,
  last_value(ideal_battery_range_km)  OVER w AS end_ideal_range_km,
  first_value(rated_battery_range_km) OVER w AS start_rated_range_km,
  last_value(rated_battery_range_km)  OVER w AS end_rated_range_km,
  avg(outside_temp)                   OVER w AS outside_temp_avg,
  -- 累计充电量：末值减初值（处理 Tesla 计数器重置边缘情况）
  coalesce(nullif(last_value(charge_energy_added) OVER w, 0),
           max(charge_energy_added) OVER w)
  - first_value(charge_energy_added)  OVER w AS charge_energy_added,
  -- 时长：末时间戳减初时间戳（分钟）
  duration_min(last_value(date) OVER w,
               first_value(date) OVER w) AS duration_min,
  type.fast_charger_type
FROM charges
JOIN type ON true
WHERE charging_process_id = $1
WINDOW w AS (
  ORDER BY date
  RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
)
LIMIT 1
```

**窗口函数 WINDOW w 的语义**：
- `RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING`：整个结果集作为一个窗口
- `first_value()` / `last_value()`：取窗口内第一条和最后一条记录的字段值
- 配合 `ORDER BY date`：确保"第一条"是时间最早的，"最后一条"是时间最晚的

### 13.2 验证逻辑

```elixir
# 验证充电量为正数
charge_energy_added = 
  case result.charge_energy_added do
    v when not is_nil(v) and v > 0 -> v
    _ -> nil  # 负值或零（数据异常）设为 nil
  end
```

---

## 14. 相位检测与修正算法

**代码位置：** `lib/teslamate/log.ex`，函数 `determine_phases/1`

Tesla API 上报的 `charger_phases` 字段在某些情况下不准确（特别是中国版车型和部分欧洲充电桩）。TeslaMate 通过统计分析进行修正：

### 14.1 检测逻辑

```sql
SELECT
  avg(charger_power * 1000.0 / nullif(charger_actual_current * charger_voltage, 0))
    AS phase_factor,      -- 实测相位因子
  avg(charger_phases)     AS reported_phases,
  avg(charger_voltage)    AS avg_voltage,
  count(*)                AS sample_count
FROM charges
WHERE charging_process_id = ?
  AND charger_actual_current > 0
  AND charger_voltage > 0
  AND charger_power > 0
```

### 14.2 相位推断规则

```
phase_factor = charger_power(W) / (charger_current(A) × charger_voltage(V))

理论值：
  单相 AC：phase_factor ≈ 1.0
  三相 AC：phase_factor ≈ 3.0
  （实际值因功率因数影响，在 0.9–1.1 和 2.7–3.3 之间）

判断逻辑：
  if sample_count < 15:
    使用 Tesla 上报的 charger_phases（样本不足，不修正）
  elif phase_factor between 2.5 and 3.5:
    实际相数 = 3
  else:
    实际相数 = 1（或 Tesla 上报值）
```

**为什么需要修正？**

部分 Tesla 车型（尤其是标准续航版）在连接三相充电桩时，Tesla API 仍上报 `charger_phases = 1`，导致 `charge_energy_used` 计算结果偏低约 3 倍。TeslaMate 通过功率/电流/电压的物理关系反推实际相数进行修正。

---

## 15. MQTT 发布集成

**代码位置：** `lib/teslamate/mqtt/pubsub/vehicle_subscriber.ex`

充电相关数据通过以下路径发布到 MQTT，供 Home Assistant / Node-RED 等平台订阅：

```
charges 记录写入成功
        ↓
Vehicle 状态机更新内部 summary 状态
        ↓
Phoenix PubSub 广播 VehicleSummary
        ↓
Mqtt.VehicleSubscriber 接收，逐字段发布到独立 Topic

teslamate/cars/{car_id}/battery_level          → "78"
teslamate/cars/{car_id}/usable_battery_level   → "76"
teslamate/cars/{car_id}/charging_state         → "Charging"
teslamate/cars/{car_id}/charger_power          → "11"
teslamate/cars/{car_id}/charger_actual_current → "16"
teslamate/cars/{car_id}/charger_voltage        → "230"
teslamate/cars/{car_id}/charger_phases         → "1"
teslamate/cars/{car_id}/charge_energy_added    → "12.34"
teslamate/cars/{car_id}/conn_charge_cable      → "IEC 62196 T2"
teslamate/cars/{car_id}/fast_charger_present   → "false"
teslamate/cars/{car_id}/ideal_battery_range_km → "380.5"
teslamate/cars/{car_id}/rated_battery_range_km → "358.2"
teslamate/cars/{car_id}/plugged_in             → "true"
teslamate/cars/{car_id}/state                  → "charging"
```

**消息属性：**
- **QoS Level 1**（至少投递一次）
- **Retained = true**（大多数字段）：MQTT Broker 保留最后一条消息，新订阅者立即收到当前状态
- **命名空间前缀**：由 `MQTT_NAMESPACE` 环境变量配置（如 `home/` 前缀）

**下游自动化示例：**
- 充电完成通知（订阅 `charging_state`，值变为 "Complete" 时推送通知）
- 低电量报警（订阅 `battery_level`，低于阈值时触发）
- 充电中自动关闭车库门（订阅 `plugged_in`）

---

## 16. 前端 UI 展示

### 16.1 实时充电仪表盘（CarLive.Summary）

**代码位置：** `lib/teslamate_web/live/car_live/summary.ex`

充电中的实时展示（每 5–20 秒刷新，与 charges 写入频率一致）：

| UI 展示内容 | 数据来源 |
|------------|----------|
| 充电功率（如 "11 kW"） | `charges.charger_power` |
| 当前电量（如 "78%"） | `charges.battery_level` |
| 续航里程（如 "380 km"） | `charges.ideal_battery_range_km` |
| 累计已充（如 "12.3 kWh"） | `charges.charge_energy_added` |
| 车外温度 | `charges.outside_temp` |
| 充电状态标签（"Charging"） | `charging_state`（API 字段，不存 DB） |
| 超充图标 | `charges.fast_charger_present` |

**实时更新路径：**
```
insert_charge() 写入 DB
      ↓
Vehicle 状态机广播 VehicleSummary（Phoenix PubSub）
      ↓
CarLive.Summary 进程接收（handle_info）
      ↓
socket.assigns 更新
      ↓
LiveView diff 推送到浏览器（WebSocket，仅变更 DOM）
```

### 16.2 充电费用界面（ChargeLive.Cost）

**路由：** `GET /charge-cost/:id`  
**代码位置：** `lib/teslamate_web/live/charge_live/cost.ex`

功能：
- 展示本次充电会话的汇总数据（来自 `charging_processes`）
- 手动录入或修改充电费用
- 重新选择计费地理围栏，触发重新计算

---

## 17. Grafana 仪表盘查询

### 17.1 充电曲线面板（来自 charges 原始数据）

```sql
SELECT
  date,
  charger_power,
  charger_actual_current,
  charger_voltage,
  battery_level,
  charge_energy_added
FROM charges
WHERE charging_process_id = $session_id
ORDER BY date ASC
```

绘制充电过程中功率/电流/电量的时间曲线。超级充电的"充电弧"（快速上升后随电量增加而平缓下降）在这里清晰可见。

### 17.2 充电效率分析

```sql
SELECT
  outside_temp,
  avg(charger_power) AS avg_power,
  avg(CASE WHEN battery_heater_on = true THEN charger_power END) AS heated_power
FROM charges
WHERE car_id = $car_id
GROUP BY ROUND(outside_temp)
ORDER BY outside_temp
```

分析不同温度下电池加热对充电功率的消耗。

### 17.3 历史充电费用趋势

```sql
SELECT
  date_trunc('month', start_date) AS month,
  sum(cost) AS total_cost,
  sum(charge_energy_added) AS total_energy,
  count(*) AS sessions
FROM charging_processes
WHERE car_id = $car_id AND cost IS NOT NULL
GROUP BY 1
ORDER BY 1
```

### 17.4 充电地点统计

```sql
SELECT
  COALESCE(g.name, a.display_name, '未知地点') AS location,
  count(*) AS sessions,
  sum(cp.charge_energy_added) AS total_kwh,
  sum(cp.cost) AS total_cost,
  avg(cp.duration_min) AS avg_duration
FROM charging_processes cp
LEFT JOIN geofences g ON g.id = cp.geofence_id
LEFT JOIN addresses a ON a.id = cp.address_id
WHERE cp.car_id = $car_id
GROUP BY 1
ORDER BY sessions DESC
```

### 17.5 电池退化追踪（AC 超充场景）

```sql
SELECT
  cp.start_date,
  cp.end_ideal_range_km,
  cp.end_battery_level
FROM charging_processes cp
WHERE cp.car_id = $car_id
  AND cp.end_battery_level >= 90  -- 近满电时测量
  AND EXISTS (
    SELECT 1 FROM charges c
    WHERE c.charging_process_id = cp.id
      AND c.fast_charger_present = true
  )
ORDER BY cp.start_date
```

---

## 18. 历史数据导入（Import 模块）

**代码位置：** `lib/teslamate/import/`

支持从 TeslaFi 和 tesla-apiscraper 导出的 CSV 文件中批量导入历史充电数据。

### 18.1 导入流程

```
用户上传 CSV 文件（HTTP multipart）
        ↓
ImportLive.Index（LiveView）接收文件
        ↓
Import.Csv 模块：解析 CSV 头部，验证字段格式
        ↓
Import.LineParser：将每行映射为 TeslaApi.Vehicle 结构体
（与真实 API 响应格式完全相同）
        ↓
Import.FakeApi（GenServer）：
  - 按时间顺序流式重放每一行
  - 注入到正常的 Vehicle 状态机
        ↓
Vehicle 状态机处理（与实时采集路径完全相同）：
  - 检测到 charging_state = "Charging" → start_charging_process
  - 逐行 insert_charge
  - 检测到充电结束 → complete_charging_process
        ↓
所有能量计算、费用计算逻辑与实时采集完全一致
```

### 18.2 导入时的特殊处理

```elixir
# 导入时跳过地理编码（避免大量 API 请求）
Log.start_charging_process(car, position_attrs, skip_geocoding: true)

# 导入完成后，Repair 服务会在后台批量补充地址信息
```

---

## 19. 完整数据流图

```
┌──────────────────────────────────────────────────────────────────────┐
│                        Tesla Cloud API                               │
│   GET /vehicle_data → charge_state / climate_state (每次轮询)       │
└───────────────────────────────┬──────────────────────────────────────┘
                                │ charging_state = "Charging"/"Starting"
                                ▼
              ┌──────────────────────────────────────┐
              │    Vehicle GenStateMachine           │
              │  lib/teslamate/vehicles/vehicle.ex   │
              │                                      │
              │  状态：{:charging, %ChargingProcess} │
              │  采样间隔：5s(>50kW) ~ 20s(<5kW)    │
              └───────────────┬──────────────────────┘
                              │
              ┌───────────────┴──────────────────────┐
              │         充电会话三阶段               │
              │                                      │
              │  1. start_charging_process()         │
              │     → INSERT charging_processes      │
              │     → INSERT positions（定位充电桩）  │
              │     → 反向地理编码 → addresses       │
              │     → 地理围栏匹配 → geofences       │
              │                                      │
              │  2. insert_charge() × N              │
              │     → INSERT charges（每5~20s一条）  │
              │                                      │
              │  3. complete_charging_process()      │
              │     → 窗口函数聚合 charges            │
              │     → 计算 charge_energy_used        │
              │     → 相位检测修正                   │
              │     → 费用计算（按围栏规则）          │
              │     → UPDATE charging_processes      │
              └───────────────┬──────────────────────┘
                              │
        ┌─────────────────────┼─────────────────────────┐
        │                     │                         │
        ▼                     ▼                         ▼
  PubSub 广播           charges 表               charging_processes 表
  VehicleSummary        （原始采样）              （聚合摘要）
        │
        ├──→ MQTT Publisher
        │    teslamate/cars/{id}/charger_power
        │    teslamate/cars/{id}/battery_level
        │    teslamate/cars/{id}/charging_state
        │    ...（15+ 字段）
        │
        ├──→ CarLive.Summary（实时仪表盘）
        │    WebSocket 推送到浏览器
        │
        ├──→ ChargeLive.Cost（费用录入）
        │    读取 charging_processes
        │
        └──→ Grafana 仪表盘
             ├── charges 表：充电功率曲线、效率分析
             └── charging_processes 表：会话统计、费用趋势
```

---

## 20. 核心 SQL 查询分析

### 20.1 采样插入（最高频）

```sql
INSERT INTO charges (
  date, battery_level, usable_battery_level,
  charge_energy_added, charger_actual_current, charger_phases,
  charger_pilot_current, charger_power, charger_voltage,
  conn_charge_cable, fast_charger_present, fast_charger_brand,
  fast_charger_type, ideal_battery_range_km, rated_battery_range_km,
  battery_heater, battery_heater_on, battery_heater_no_power,
  not_enough_power_to_heat, outside_temp, charging_process_id,
  inserted_at, updated_at
) VALUES (...)
RETURNING charge_energy_added, ideal_battery_range_km,
          rated_battery_range_km, outside_temp
-- read_after_writes：回读 numeric 精确存储值
```

### 20.2 会话聚合（会话结束时执行一次）

```sql
WITH type AS (
  SELECT mode() WITHIN GROUP (ORDER BY fast_charger_type) AS fast_charger_type
  FROM charges WHERE charging_process_id = $1 AND charger_power > 0
)
SELECT
  first_value(date)                    OVER w AS start_date,
  last_value(date)                     OVER w AS end_date,
  first_value(battery_level)           OVER w AS start_battery_level,
  last_value(battery_level)            OVER w AS end_battery_level,
  first_value(ideal_battery_range_km)  OVER w AS start_ideal_range_km,
  last_value(ideal_battery_range_km)   OVER w AS end_ideal_range_km,
  first_value(rated_battery_range_km)  OVER w AS start_rated_range_km,
  last_value(rated_battery_range_km)   OVER w AS end_rated_range_km,
  avg(outside_temp)                    OVER w AS outside_temp_avg,
  coalesce(nullif(last_value(charge_energy_added) OVER w, 0),
           max(charge_energy_added) OVER w)
  - first_value(charge_energy_added)   OVER w AS charge_energy_added,
  duration_min(last_value(date) OVER w, first_value(date) OVER w) AS duration_min,
  type.fast_charger_type
FROM charges JOIN type ON true
WHERE charging_process_id = $1
WINDOW w AS (ORDER BY date RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
LIMIT 1
```

### 20.3 电网侧能量积分（AC 充电场景）

```sql
WITH intervals AS (
  SELECT
    charger_actual_current * charger_voltage * $phases / 1000.0
    * EXTRACT(epoch FROM (date - lag(date) OVER (ORDER BY date))) / 3600
    AS energy_kwh
  FROM charges WHERE charging_process_id = $1
),
dc_intervals AS (
  SELECT
    charger_power
    * EXTRACT(epoch FROM (date - lag(date) OVER (ORDER BY date))) / 3600
    AS energy_kwh
  FROM charges WHERE charging_process_id = $1 AND charger_phases IS NULL
)
SELECT sum(energy_kwh) FROM intervals WHERE energy_kwh >= 0
UNION ALL
SELECT sum(energy_kwh) FROM dc_intervals WHERE energy_kwh >= 0
```

### 20.4 相位检测分析查询

```sql
SELECT
  avg(charger_power * 1000.0 / nullif(charger_actual_current * charger_voltage, 0))
    AS phase_factor,
  avg(charger_phases)  AS reported_phases,
  avg(charger_voltage) AS avg_voltage,
  count(*)             AS sample_count
FROM charges
WHERE charging_process_id = $1
  AND charger_actual_current > 0
  AND charger_voltage > 0
  AND charger_power > 0
```

### 20.5 最近充电会话查询（仪表盘加载）

```sql
SELECT cp.*, a.display_name, g.name AS geofence_name
FROM charging_processes cp
LEFT JOIN addresses a ON a.id = cp.address_id
LEFT JOIN geofences g ON g.id = cp.geofence_id
WHERE cp.car_id = $1
ORDER BY cp.start_date DESC
LIMIT 10
```

---

## 21. 数据量估算

### 21.1 单车年度 charges 估算

| 充电场景 | 单次时长 | 采样间隔 | 单次条数 | 年频率 | 年度总量 |
|----------|----------|----------|----------|--------|----------|
| 超级充电（50+ kW） | 30 分钟 | 5 秒 | 360 | 50 次/年 | 18,000 |
| 家用慢充（7 kW） | 6 小时 | 15 秒 | 1,440 | 150 次/年 | 216,000 |
| 公共桩（11 kW） | 2 小时 | 10 秒 | 720 | 50 次/年 | 36,000 |
| 充电暂停等待 | 15 分钟 | 30 秒 | 30 | 50 次/年 | 1,500 |
| **合计** | | | | | **~271,500 条/年** |

### 21.2 存储空间估算

每条 charges 记录约 **150–200 字节**（含索引，字段较少于 positions）。

| 规模 | 年度行数 | 年度存储 | 5 年存储 |
|------|----------|----------|----------|
| 轻度用户（少充电） | ~8 万 | ~12 MB | ~60 MB |
| 正常用户 | ~27 万 | ~41 MB | ~205 MB |
| 重度用户（频繁超充） | ~60 万 | ~90 MB | ~450 MB |

### 21.3 与 positions 的量级对比

```
positions：  ~660,000 行/年  （行驶+空闲）
charges：    ~271,500 行/年  （约 positions 的 41%）
```

charges 在数量上略少于 positions，但单条记录包含更多数值型字段（电流、电压、相位等），单位存储更高。

---

## 22. 设计总结

| 设计决策 | 原因 |
|----------|------|
| `charges` 与 `charging_processes` 分表 | 原始曲线数据与汇总报告分离，查询时避免大量扫描 |
| `charge_energy_added` 存累计值而非增量 | 与 Tesla API 保持一致，避免采样丢失导致累计误差 |
| `read_after_writes` 用于 numeric 字段 | 保证应用层拿到 PostgreSQL numeric 精确存储值，防止浮点误差 |
| 同时存储 `added`（DC）和 `used`（AC） | 允许用户对比充电损耗，费用计算取最大值更稳健 |
| 动态采样频率（5–20 秒） | 超充曲线需要高频，慢充恒功率低频即可，平衡精度与存储 |
| `charger_phases` 统计修正 | 部分车型 API 上报不准确，物理法则反推更可靠 |
| 离线充电检测（续航差值阈值） | 解决网络中断场景的数据完整性，但只有两个端点数据 |
| 费用计算延迟到会话结束 | 避免充电中途重复计算，所有参数在会话结束后才完整 |
| 地理围栏在会话开始时绑定 | 位置确定性优先，即使后续更改围栏设置也不影响历史记录 |
| Import 模块复用同一套逻辑 | 历史数据与实时数据质量一致，不存在两套计算标准 |

---

*本文档由 Claude Code 深度分析源码生成，覆盖 charges/charging_processes 表的完整技术链路。*  
*参考文件：`lib/teslamate/log/charge.ex`、`lib/teslamate/log/charging_process.ex`、`lib/teslamate/log.ex`、`lib/teslamate/vehicles/vehicle.ex`、`lib/teslamate/mqtt/pubsub/vehicle_subscriber.ex`、`lib/teslamate/import/`、`priv/repo/migrations/`*
