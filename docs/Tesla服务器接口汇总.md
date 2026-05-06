# TeslaMate 对外 HTTP 接口汇总

> 本文档汇总 TeslaMate 所有对外发起的 HTTP/WebSocket 请求，
> 涵盖 Tesla 官方接口、OpenStreetMap 地理编码、GitHub 更新检查三个外部服务。

---

## 目录

1. [Tesla Owner REST API](#1-tesla-owner-rest-api)
2. [Tesla Auth 认证 API](#2-tesla-auth-认证-api)
3. [Tesla Streaming WebSocket API](#3-tesla-streaming-websocket-api)
4. [Nominatim 地理编码 API](#4-nominatim-地理编码-api)
5. [GitHub Releases API](#5-github-releases-api)
6. [网络层配置与连接池](#6-网络层配置与连接池)
7. [接口调用频率汇总](#7-接口调用频率汇总)
8. [错误码与重试策略](#8-错误码与重试策略)

---

## 1. Tesla Owner REST API

### 基础信息

| 项目 | 值 |
|-----|---|
| 全球域名 | `https://owner-api.teslamotors.com` |
| 中国域名 | `https://owner-api.vn.cloud.tesla.cn` |
| 环境变量覆盖 | `TESLA_API_HOST` |
| 认证方式 | `Authorization: Bearer {access_token}` |
| 超时时间 | 35 秒（`receive_timeout: 35_000`） |
| 连接池大小 | 10（`TESLA_API_POOL_SIZE` 可调） |
| User-Agent | `TeslaMate/{版本号}` |

**源文件**：`lib/tesla_api.ex`、`lib/tesla_api/vehicle.ex`、`lib/tesla_api/middleware/token_auth.ex`

---

### 1.1 获取车辆列表

```
GET {TESLA_API_HOST}/api/1/products
```

**用途**：启动时或重新登录时枚举账号下所有车辆

**请求头**：
```
Authorization: Bearer {access_token}
User-Agent: TeslaMate/{version}
```

**响应示例（成功）**：
```json
{
  "response": [
    {
      "id": 12345678901234567,
      "vehicle_id": 1234567890,
      "vin": "5YJ3E1EA1JF000001",
      "display_name": "My Tesla",
      "state": "online",
      "option_codes": "AD15,MDL3,PBSB,RENA,...",
      "api_version": 36
    }
  ]
}
```

**调用时机**：
- `TeslaMate.Api.list_vehicles/0` 被调用时
- 车辆上线时（`preload_vehicle`：对每辆 `state=online` 的车辆额外调用 `get_with_state`）

**源码位置**：`lib/tesla_api/vehicle.ex:25-36`

---

### 1.2 获取车辆基础状态

```
GET {TESLA_API_HOST}/api/1/vehicles/{vehicle_id}
```

**用途**：仅获取车辆的在线/离线/睡眠状态，**不唤醒**车辆

**请求头**：同 1.1

**响应示例**：
```json
{
  "response": {
    "id": 12345678901234567,
    "state": "asleep",
    "display_name": "My Tesla"
  }
}
```

**返回的 `state` 取值**：

| 值 | 含义 |
|---|-----|
| `"online"` | 车辆在线可通信 |
| `"asleep"` | 车辆休眠 |
| `"offline"` | 车辆离线 |

**调用时机**：
- 车辆处于 `asleep` / `offline` / `suspended` / `start` 状态时：先调用此接口判断是否上线，若已上线再调用 1.3
- `fetch_with_unreachable_assumption/2`：先轻量查询，发现 `online` 后再发完整查询

**源码位置**：`lib/tesla_api/vehicle.ex:38-48`

---

### 1.3 获取车辆完整状态数据（vehicle_data）★ 核心接口

```
GET {TESLA_API_HOST}/api/1/vehicles/{vehicle_id}/vehicle_data
    ?endpoints=charge_state;climate_state;closures_state;drive_state;gui_settings;location_data;vehicle_config;vehicle_state;vehicle_data_combo
```

**用途**：获取车辆全量传感器数据，包含行驶、充电、气候、位置等所有子状态

**请求头**：同 1.1

**查询参数**：

| 参数 | 值 | 含义 |
|-----|---|-----|
| `endpoints` | 多个值用 `;` 分隔 | 请求的数据子集 |

**请求的 endpoints 详解**：

| endpoint | 对应数据 | 用途 |
|----------|---------|-----|
| `charge_state` | 充电状态、SOC、续航里程、充电功率 | 充电采样、位置快照 |
| `climate_state` | 内外温度、空调、加热器状态 | 位置快照、休眠判断 |
| `drive_state` | 坐标、速度、功率、档位、时间戳 | 位置记录、行驶检测 |
| `location_data` | 精确 GPS 位置 | 配合 drive_state |
| `vehicle_state` | 车门/行李箱、里程表、锁定状态、固件版本 | 位置快照、休眠判断、固件同步 |
| `vehicle_config` | 车型、颜色、轮毂、扰流板 | 车辆信息识别 |
| `closures_state` | 车门开合状态 | 辅助休眠判断 |
| `gui_settings` | 单位设置 | 辅助 |
| `vehicle_data_combo` | 组合端点 | 新版 API 兼容 |

**响应示例（简化）**：
```json
{
  "response": {
    "id": 12345678901234567,
    "state": "online",
    "drive_state": {
      "latitude": 37.4120,
      "longitude": -122.0150,
      "speed": 0,
      "power": 0,
      "shift_state": "P",
      "timestamp": 1714500000000,
      "heading": 180
    },
    "charge_state": {
      "battery_level": 80,
      "ideal_battery_range": 280.5,
      "battery_range": 260.3,
      "charging_state": "Disconnected",
      "charge_energy_added": 0.0,
      "charger_power": 0
    },
    "climate_state": {
      "inside_temp": 22.5,
      "outside_temp": 18.0,
      "is_climate_on": false,
      "is_preconditioning": false
    },
    "vehicle_state": {
      "odometer": 12345.6,
      "car_version": "2024.38.4 abc1234",
      "locked": true,
      "df": 0, "pf": 0, "dr": 0, "pr": 0,
      "ft": 0, "rt": 0,
      "is_user_present": false,
      "sentry_mode": false
    },
    "vehicle_config": {
      "car_type": "model3",
      "trim_badging": "74D",
      "exterior_color": "DeepBlue",
      "wheel_type": "Pinwheel18"
    }
  }
}
```

**调用时机与频率**：

| 状态 | 调用间隔 | 环境变量 |
|-----|---------|---------|
| `online`（静止） | 60 秒 | `POLLING_ONLINE_INTERVAL` |
| `driving`（行驶中） | **2.5 秒** | `POLLING_DRIVING_INTERVAL` |
| `charging`（充电中） | **5~20 秒**（按功率动态调整） | `POLLING_CHARGING_INTERVAL` |
| `updating`（更新中） | 15 秒 | 硬编码 |
| `asleep`/`offline`（唤醒后首次） | 立即 | — |

**若返回 408（vehicle_unavailable）**，则降级调用 1.2 的轻量接口。

**源码位置**：`lib/tesla_api/vehicle.ex:51-67`

---

### REST API HTTP 状态码处理

| 状态码 | 错误原因 | TeslaMate 处理方式 |
|-------|---------|-----------------|
| 200 | 成功 | 正常解析响应 |
| 401 | Token 无效/过期 | 触发 Token 刷新（最多 5 次熔断后停止轮询） |
| 404 + `"not_found"` | 车辆不存在 | 熔断计数（8次/20分钟后终止进程） |
| 405 + `"in service"` | 车辆正在维修 | 关闭进行中的行程，等待 60s 重试 |
| 408 + `"unavailable"` | 车辆无响应（休眠或网络问题） | 降级为轻量查询 |
| 429 | 请求频率过高 | 读取 `retry-after` 响应头，等待指定秒数 |
| 504 | 网关超时 | 记录 timeout 错误，按状态决定重试间隔 |
| 5xx | 服务器错误 | Logger.warning，重试 |

---

## 2. Tesla Auth 认证 API

### 基础信息

| 项目 | 值 |
|-----|---|
| 默认域名 | `https://auth.tesla.com` |
| 环境变量覆盖 | `TESLA_AUTH_HOST` |
| OAuth 路径 | `/oauth2/v3`（可用 `TESLA_AUTH_PATH` 覆盖） |
| 中国域名 | Token 前缀 `cn-` 时自动识别 |
| 超时时间 | 60 秒（`receive_timeout: 60_000`） |
| User-Agent | `TeslaMate/{版本号}` |
| Accept | `text/html,application/xhtml+xml,...` |
| Accept-Language | `en-US,de-DE;q=0.5` |

**源文件**：`lib/tesla_api/auth.ex`、`lib/tesla_api/auth/refresh.ex`

---

### 2.1 刷新 Access Token

```
POST {issuer_url}/token
Content-Type: application/json
```

**请求体**：
```json
{
  "grant_type": "refresh_token",
  "scope": "openid email offline_access",
  "client_id": "ownerapi",
  "refresh_token": "eyJhbGciOiJS..."
}
```

> `client_id` 可通过 `TESLA_AUTH_CLIENT_ID` 环境变量覆盖

**响应示例（成功）**：
```json
{
  "access_token": "eyJhbGciOiJSUzI1NiIs...",
  "token_type": "Bearer",
  "expires_in": 28800,
  "refresh_token": "eyJhbGciOiJS...",
  "created_at": 1714500000
}
```

**调用时机**：

| 场景 | 触发条件 | 调用方 |
|-----|---------|-------|
| 定期刷新 | `expires_in × 75%` 后（约 6 小时） | `TeslaMate.Api.schedule_refresh/2` |
| 启动恢复 | 程序重启，从数据库读取旧 Token | `TeslaMate.Api.init/1` |
| 401 响应 | REST API 返回 401 | `TeslaMate.Api.handle_result/3` |
| 刷新失败 | 5 分钟后自动重试 | `TeslaMate.Api.handle_info(:refresh_auth)` |
| 首次登录 | 用户提交 Tokens 时 | `TeslaMate.Api.sign_in/2` |

**issuer_url 推导逻辑**：
```
Token 前缀    → issuer_url
qts-...      → TESLA_AUTH_HOST + TESLA_AUTH_PATH
eu-...       → TESLA_AUTH_HOST + TESLA_AUTH_PATH
cn-...       → TESLA_AUTH_HOST + TESLA_AUTH_PATH (中国区)
其他          → 解码 JWT payload 中的 iss 字段
```

**熔断保护**：401 错误 ≥ 5 次/10分钟 → 删除内存中的 Auth，停止所有轮询，等待用户重新登录

**源码位置**：`lib/tesla_api/auth/refresh.ex`、`lib/teslamate/api.ex:177-204`

---

## 3. Tesla Streaming WebSocket API

### 基础信息

| 项目 | 值 |
|-----|---|
| 全球地址 | `wss://streaming.vn.teslamotors.com/streaming/` |
| 中国地址 | `wss://streaming.vn.cloud.tesla.cn/streaming/` |
| 环境变量覆盖 | `TESLA_WSS_HOST` |
| 协议 | WebSocket (TLS) |
| 连接超时 | 15 秒 |
| 接收超时 | 30 秒（无数据则断开重连） |
| TLS 证书 | 使用 CAStore 内置证书（可用 `TESLA_WSS_TLS_ACCEPT_INVALID_CERTS=true` 跳过验证） |
| 车辆 ID | 默认用 `vid`，设置 `TESLA_WSS_USE_VIN=true` 时改用 VIN |

**源文件**：`lib/tesla_api/stream.ex`、`lib/tesla_api/stream/data.ex`

---

### 3.1 建立订阅连接

**连接建立后**，客户端发送订阅消息：

```json
{
  "msg_type": "data:subscribe_oauth",
  "token": "{access_token}",
  "value": "speed,odometer,soc,elevation,est_heading,est_lat,est_lng,power,shift_state,range,est_range,heading",
  "tag": "{vehicle_id}"
}
```

**订阅的字段列表**：

| 字段 | 类型 | 含义 |
|-----|-----|-----|
| `speed` | Integer | 速度（英里/小时） |
| `odometer` | Float | 里程表（英里） |
| `soc` | Integer | 电池电量（%） |
| `elevation` | Integer | 海拔（米） |
| `est_heading` | Integer | 估算航向（度） |
| `est_lat` | Float | 估算纬度 |
| `est_lng` | Float | 估算经度 |
| `power` | Integer | 当前功率（kW，负数=充电/回收） |
| `shift_state` | String | 档位（D/N/R/P/null） |
| `range` | Integer | 额定续航（英里） |
| `est_range` | Integer | 估算续航（英里） |
| `heading` | Integer | 真实航向（度） |

---

### 3.2 服务端推送数据格式

**成功数据帧**（`msg_type: "data:update"`）：
```json
{
  "msg_type": "data:update",
  "tag": "1234567890",
  "value": "1714500000000,60,12345.6,80,150,270,37.412,-122.015,-50,D,260,255,275"
}
```

> `value` 为 CSV 格式，字段顺序：`time,speed,odometer,soc,elevation,est_heading,est_lat,est_lng,power,shift_state,range,est_range,heading`

**握手消息**（`msg_type: "control:hello"`）：
```json
{
  "msg_type": "control:hello",
  "connection_timeout": 30000
}
```

---

### 3.3 服务端错误消息

| `error_type` | `value` | 处理方式 |
|------------|---------|---------|
| `vehicle_disconnected` | — | 指数退避重连（驾驶中基数 1.3，其他最长 30s） |
| `vehicle_disconnected`（>10次） | — | 通知 `too_many_disconnects`，由 Vehicle 进程重建连接 |
| `vehicle_error` | `"Vehicle is offline"` | 触发 REST 轮询确认实际状态 |
| `client_error` | `"Can't validate token..."` | `tokens_expired`，重建 WebSocket 连接 |
| `client_error` | `"owner_api error:..."` | 关闭连接 |

---

### 3.4 取消订阅

**主动断开**时发送：
```json
{
  "msg_type": "data:unsubscribe",
  "tag": "{vehicle_id}"
}
```

---

### 3.5 连接生命周期

```
启用流式 API 且状态为 online/driving/suspended
  → connect_stream()
  → WebSocket 握手（TLS）
  → handle_connect → 发送 data:subscribe_oauth
  → 等待 data:update 推送（30s 超时）
  → 超时 → 关闭 + 重连（指数退避）
  → 断开驾驶/充电/睡眠 → disconnect_stream() + 发送 data:unsubscribe
```

**重连策略（指数退避）**：
```
延迟(n) = base^n 秒，限制在 [min_seconds, max_seconds]
驾驶中：base=1.3，max=8s（快速重连）
静止中：min=15s，max=30s（保守重连）
```

---

## 4. Nominatim 地理编码 API

### 基础信息

| 项目 | 值 |
|-----|---|
| 域名 | `https://nominatim.openstreetmap.org` |
| 协议 | HTTPS REST |
| 超时时间 | 30 秒 |
| 连接池大小 | 3（固定，防止超出 OSM 频率限制） |
| User-Agent | `TeslaMate/{版本号}` |
| 代理支持 | `NOMINATIM_PROXY` 环境变量（仅支持 HTTP 代理） |

**源文件**：`lib/teslamate/locations/geocoder.ex`

---

### 4.1 逆地理编码（坐标 → 地址）

```
GET https://nominatim.openstreetmap.org/reverse
    ?format=jsonv2
    &addressdetails=1
    &extratags=1
    &namedetails=1
    &zoom=19
    &lat={纬度}
    &lon={经度}
Accept-Language: {用户设置的语言，如 zh-CN、en}
```

**参数说明**：

| 参数 | 值 | 含义 |
|-----|---|-----|
| `format` | `jsonv2` | 返回 JSON v2 格式 |
| `addressdetails` | `1` | 返回详细地址组件 |
| `extratags` | `1` | 返回扩展标签（如建筑名） |
| `namedetails` | `1` | 返回名称详情（alt_name 等） |
| `zoom` | `19` | 精度级别，19 = **建筑级别**（最高精度） |

**响应示例**：
```json
{
  "osm_type": "way",
  "osm_id": 123456789,
  "display_name": "Tesla Supercharger, 1 Tesla Road, Palo Alto, Santa Clara County, California, 94304, United States",
  "lat": "37.4120",
  "lon": "-122.0150",
  "address": {
    "house_number": "1",
    "road": "Tesla Road",
    "neighbourhood": "South Palo Alto",
    "city": "Palo Alto",
    "county": "Santa Clara County",
    "state": "California",
    "postcode": "94304",
    "country": "United States"
  },
  "namedetails": {
    "name": "Tesla Supercharger",
    "alt_name": "Tesla SC"
  },
  "extratags": {}
}
```

**调用时机**：
- 行程关闭时（起点和终点各调用一次）
- 充电会话开始时（充电位置）
- Repair 服务修复历史缺失地址时

**缓存策略（Cache-Aside）**：
```
调用 reverse_lookup(lat, lng)
  → 得到 osm_id + osm_type
  → 查询 addresses 表：SELECT * WHERE osm_id=? AND osm_type=?
    → 已有记录 → 直接返回（不再调用 API）
    → 无记录   → INSERT 新地址记录
```

**源码位置**：`lib/teslamate/locations/geocoder.ex:15-28`

---

### 4.2 批量 OSM ID 查询（地址语言刷新）

```
GET https://nominatim.openstreetmap.org/lookup
    ?osm_ids=W123456789,W987654321,N111222333,...
    &format=jsonv2
    &addressdetails=1
    &extratags=1
    &namedetails=1
    &zoom=19
Accept-Language: {新语言}
```

**参数说明**：

| 参数 | 格式 | 说明 |
|-----|-----|-----|
| `osm_ids` | `W{id},N{id},R{id}` | W=Way，N=Node，R=Relation，最多 50 个 |

**返回**：与 `/reverse` 相同的地址数组

**调用时机**：用户在设置页面更改显示语言后，`Locations.refresh_addresses/1` 批量刷新

**批处理策略**：
- 每批 50 条地址
- 批次之间 sleep **1500ms**（遵守 OSM 每 IP 每秒 1 请求的限制）
- 跳过 `osm_type == "unknown"` 的失败占位记录

**源码位置**：`lib/teslamate/locations/geocoder.ex:32-63`

---

### 4.3 错误处理

| 场景 | 响应内容 | 处理方式 |
|-----|---------|---------|
| 坐标无法解析 | `{"error": "Unable to geocode"}` | 写入 `osm_type="unknown"` 占位记录 |
| API 错误 | `{"error": "具体原因"}` | 返回 `{:error, {:geocoding_failed, reason}}` |
| 网络失败 | 连接错误 | `:fuse` 熔断（5次/3分钟 → 熔断15分钟） |
| HTTP 错误码 | 4xx/5xx | 返回 `{:error, reason}` |

---

## 5. GitHub Releases API

### 基础信息

| 项目 | 值 |
|-----|---|
| 域名 | `https://api.github.com` |
| 超时时间 | 30 秒 |
| 连接池大小 | 1（固定） |
| User-Agent | `TeslaMate/{版本号}` |

**源文件**：`lib/teslamate/updater.ex`

---

### 5.1 查询最新发布版本

```
GET https://api.github.com/repos/teslamate-org/teslamate/releases/latest
User-Agent: TeslaMate/{version}
```

**响应示例**：
```json
{
  "tag_name": "v3.0.1",
  "prerelease": false,
  "draft": false,
  "name": "TeslaMate v3.0.1",
  "published_at": "2024-10-01T00:00:00Z"
}
```

**调用时机**：
- 启动后 **5 分钟**首次检查（可通过 `check_after` 参数配置）
- 之后每 **72 小时**检查一次（`interval` 参数可配置）

**版本比较逻辑**：
```elixir
case Version.compare(current_version, latest_version) do
  :lt -> 有新版本，在 UI 显示升级提示
  _   -> 已是最新，不提示
end
```

**特殊情况**：
- `prerelease: true` 或 `draft: true` → 忽略，不提示升级
- 返回非 `v{semver}` 格式的 tag → `{:error, :invalid_release_tag}`

**源码位置**：`lib/teslamate/updater.ex:87-98`

---

## 6. 网络层配置与连接池

TeslaMate 使用 **Finch** HTTP 客户端，配置独立连接池：

```elixir
# lib/teslamate/http.ex
%{
  "https://owner-api.teslamotors.com" => [size: 10],  # TESLA_API_POOL_SIZE
  "https://nominatim.openstreetmap.org" => [size: 3], # + NOMINATIM_PROXY 可选
  "https://api.github.com" => [size: 1],
  :default => [size: 5]                               # HTTP_POOL_SIZE
}
```

**连接池超时**：`HTTP_POOL_TIMEOUT`（默认 10000 ms）

### 代理配置

仅 Nominatim 支持 HTTP 代理（用于国内访问 OSM）：
```
NOMINATIM_PROXY=http://proxy.example.com:8080
```

Tesla API 和 WebSocket 不通过代理（直连）。

### Tesla 中国区自动切换

根据 Access Token 的前缀自动选择区域接口：

| Token 前缀 | API Host | Streaming Host |
|-----------|---------|---------------|
| `cn-...` | `owner-api.vn.cloud.tesla.cn` | `streaming.vn.cloud.tesla.cn` |
| `qts-...` | 全球 | 全球 |
| `eu-...` | 全球（欧区） | 全球 |
| 其他（JWT） | 从 `iss` 字段推导 | 全球 |

---

## 7. 接口调用频率汇总

| 接口 | 正常频率 | 最高频率 | 触发条件 |
|-----|---------|---------|---------|
| `GET /api/1/vehicles/{id}` | 30s（睡眠中） | 5s（错误重试） | 状态监测 |
| `GET /api/1/vehicles/{id}/vehicle_data` | 60s（在线静止） | **2.5s**（行驶中） | 数据采集 |
| `GET /api/1/products` | 很少（启动/重登录） | — | 车辆发现 |
| `POST /oauth2/v3/token` | 每 6 小时 | 每 5 分钟（失败重试） | Token 刷新 |
| WebSocket 连接 | 持续保持 | — | online/driving/suspended |
| `GET /reverse` | 每次行程结束 2 次 | — | 逆地理编码 |
| `GET /lookup` | 语言切换时批量 | — | 地址语言刷新 |
| Repair 地址修复 | 每 1 小时 | — | 补偿缺失地址 |
| `GET /releases/latest` | 每 72 小时 | — | 版本检查 |

---

## 8. 错误码与重试策略

### Tesla REST API 重试间隔

| 当前状态 | 出错后等待时间 |
|---------|-------------|
| `driving` | 10 秒 |
| `charging` | 15 秒 |
| `online` | 20 秒 |
| 其他 | 30 秒 |

### Token 熔断器

```
fuse: api.unauthorized
阈值: 5 次 401 错误 / 10 分钟
熔断后: 删除内存 Auth，停止轮询
恢复方式: 用户重新登录（不自动重置）
```

### 车辆丢失熔断器

```
fuse: VehicleNotFound
阈值: 8 次 404 错误 / 20 分钟
熔断后: 终止该车辆的 Vehicle 进程
恢复间隔: 10 分钟后重置
```

### Nominatim 熔断器

```
fuse: :addr_fuse
阈值: 5 次失败 / 3 分钟
熔断后: 停止地址查询（保留 NULL，等待 Repair 服务重试）
自动恢复: 15 分钟后重置
```

### WebSocket 重连退避

```elixir
延迟(n次) = base^n 秒
驾驶中：base=1.3，限制 max=8s（快速重连，避免漏记行驶数据）
静止中：min=15s，max=30s（保守重连，节省连接资源）
```
