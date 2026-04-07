# Godel Rescheduler 架构分析

## 1. 项目概述

**Godel Rescheduler** 是 [Godel 统一调度系统](https://github.com/kubewharf/godel-scheduler) 的重调度组件，由字节跳动 KubeWharf 团队开发。它作为 Kubernetes 集群中的独立控制器运行，持续监控集群状态并通过生成 **Movement CRD** 实现 Pod 的智能迁移，与 Godel Scheduler 形成完整的"调度-重调度"闭环。

---

## 2. 系统架构总览

```mermaid
%%{init: {'theme': 'base', 'themeVariables': { 'primaryColor': '#E8F4FD', 'primaryTextColor': '#1a1a2e', 'primaryBorderColor': '#4A90D9', 'lineColor': '#4A90D9', 'secondaryColor': '#FFF3E0', 'tertiaryColor': '#E8F5E9', 'background': '#FAFBFC', 'mainBkg': '#E8F4FD', 'nodeBorder': '#4A90D9', 'clusterBkg': '#F5F7FA', 'clusterBorder': '#B0BEC5', 'titleColor': '#1a1a2e', 'edgeLabelBackground': '#FAFBFC' }}}%%
graph TB
    subgraph K8S["Kubernetes API Server"]
        direction LR
        Pod["Pod"]
        Node["Node"]
        PVC["PVC"]
        PDB["PDB"]
        Movement["Movement CRD"]
        Scheduler_CRD["Scheduler CRD"]
        NMNode["NMNode CRD"]
        CNR["CustomNodeResource"]
    end

    subgraph GR["Godel Rescheduler"]
        direction TB
        EP["Entry Point<br/>cmd/godel-rescheduler"]
        RS["Rescheduler Core<br/>主协调器"]
        EH["Event Handler<br/>事件处理器"]
        RC["Rescheduler Cache<br/>集群状态缓存"]
        SL["Snapshot Lister<br/>快照池管理"]
        MR["Movement Recycler<br/>Movement 回收器"]

        subgraph PC_GROUP["Policy Controllers"]
            PC1["PolicyController #1"]
            PC2["PolicyController #2"]
            PCN["PolicyController #N"]
        end

        subgraph FW["Plugin Framework 插件框架"]
            DP["Detector Plugins<br/>检测插件"]
            AP["Algorithm Plugins<br/>算法插件"]
            PSS["PolicyStoreSyncer<br/>策略存储同步插件"]
        end

        subgraph PLUGINS["内置插件"]
            BP["BinPacking<br/>装箱优化"]
            TH["Throttle<br/>限流"]
            GT["GroupThrottle<br/>分组限流"]
            PT["Protection<br/>保护"]
            PDBC["PDBChecker<br/>PDB 检查"]
            PEND["PendingChecker<br/>Pending 检查"]
        end

        subgraph MG["Movement Generator"]
            REL["Relation Builder<br/>依赖关系构建"]
            CHK["PDB Checker<br/>PDB 合规检查"]
            GEN["Batch Generator<br/>批次生成器"]
        end
    end

    subgraph GS["Godel Scheduler"]
        DISP["Dispatcher<br/>分发器"]
        SCHED["Scheduler<br/>调度器"]
        BIND["Binder<br/>绑定器"]
    end

    EP --> RS
    K8S -- "Watch Events" --> EH
    EH --> RC
    RS --> PC_GROUP
    RC --> SL
    PC1 & PC2 & PCN --> FW
    DP & AP --> PLUGINS
    PSS --> PLUGINS
    PC_GROUP --> MG
    MG -- "创建 Movement CRD" --> Movement
    Movement -- "读取/通知" --> GS
    GS -- "调度 Pod 到推荐节点" --> K8S
    MR -- "清理过期 Movement" --> Movement

    style K8S fill:#E3F2FD,stroke:#1565C0,stroke-width:2px
    style GR fill:#FAFBFC,stroke:#4A90D9,stroke-width:2px
    style GS fill:#E8F5E9,stroke:#2E7D32,stroke-width:2px
    style PC_GROUP fill:#FFF3E0,stroke:#E65100,stroke-width:1px
    style FW fill:#F3E5F5,stroke:#6A1B9A,stroke-width:1px
    style PLUGINS fill:#FCE4EC,stroke:#AD1457,stroke-width:1px
    style MG fill:#E0F7FA,stroke:#00695C,stroke-width:1px
```

---

## 3. 目录结构

```
godel-rescheduler/
├── cmd/godel-rescheduler/           # 应用入口
│   ├── main.go                      # 程序主入口
│   └── app/                         # CLI & 服务器启动
│       ├── server.go                # 服务器运行逻辑（健康检查/选主/tracing）
│       ├── config/                  # 服务器配置结构
│       ├── options/                 # 命令行参数定义
│       └── util/                    # 端口/configz 工具
│
├── pkg/godel-rescheduler/           # 核心逻辑
│   ├── rescheduler.go               # Rescheduler 主结构体 & 主循环
│   ├── rescheduler_handler.go       # FrameworkHandle 实现
│   ├── eventhandler.go              # K8s 资源事件监听
│   ├── scheduler_options.go         # 调度器配置选项
│   │
│   ├── apis/config/                 # 配置 API 类型定义
│   │   ├── config.go                # GodelReschedulerConfiguration
│   │   ├── types.go                 # BinPackingArgs 等插件参数
│   │   └── defaults.go              # 默认配置值
│   │
│   ├── cache/                       # 缓存层
│   │   ├── cache.go                 # ReschedulerCache（包装 SchedulerCache）
│   │   ├── snapshot.go              # ReschedulingSnapshot & SnapshotLister
│   │   ├── store_switch.go          # CommonStoresSwitch 多存储管理
│   │   ├── commonstores/            # 自定义存储（pending_pod_store, throttle_store）
│   │   └── policies/                # PolicyStore 接口和 CheckResult
│   │
│   ├── framework/                   # 插件框架
│   │   ├── api/                     # 核心接口定义
│   │   │   ├── interface.go         # DetectorPlugin / AlgorithmPlugin / PolicyStoreSyncerPlugin
│   │   │   └── types.go             # DetectorResult / RescheduleResult / PodMovement
│   │   ├── runtime/                 # 运行时 & 指标
│   │   │   └── registry/            # 插件注册表
│   │   └── plugins/                 # 内置插件实现
│   │       ├── bin-packing/         # BinPacking（装箱优化）
│   │       ├── throttle/            # Throttle（限流）
│   │       ├── group-throttle/      # GroupThrottle（分组限流）
│   │       ├── protection/          # Protection（Pod 保护）
│   │       ├── pdbchecker/          # PDBChecker（PDB 合规）
│   │       └── pendingchecker/      # PendingChecker（Pending 状态检查）
│   │
│   ├── policycontroller/            # 策略执行控制器
│   │   ├── policycontroller.go      # 策略生命周期管理 & 触发器
│   │   ├── movementcontroller.go    # Movement CRD 创建/驱逐/回收
│   │   └── generator/               # Movement 批次生成
│   │       ├── generator.go         # 批次拆分算法
│   │       ├── checker/             # PDB 合规前置检查
│   │       └── relation/            # Pod 依赖关系建模
│   │
│   ├── policyconfig/                # 策略配置解析 & 插件实例化
│   ├── movementrecycler/            # Movement CRD 过期清理
│   └── metrics/                     # Prometheus 指标
│
├── pkg/util/                        # 通用工具
├── pkg/requests/                    # HTTP 请求工具
├── manifests/                       # K8s 部署 YAML
├── docs/                            # 文档
├── hack/                            # 构建脚本
├── docker/                          # Docker 构建
└── vendor/                          # Go 依赖
```

---

## 4. 核心组件详解

### 4.1 Rescheduler Core（主协调器）

**文件**: `pkg/godel-rescheduler/rescheduler.go`

Rescheduler 是系统的核心协调器，以**10 秒**间隔运行主循环：

```mermaid
%%{init: {'theme': 'base', 'themeVariables': { 'primaryColor': '#E8F4FD', 'primaryTextColor': '#1a1a2e', 'primaryBorderColor': '#4A90D9', 'lineColor': '#4A90D9', 'background': '#FAFBFC' }}}%%
sequenceDiagram
    participant Main as main()
    participant RS as Rescheduler
    participant MR as MovementRecycler
    participant PC as PolicyController

    Main->>RS: Run(ctx)
    loop 每 10 秒
        RS->>MR: CleanAllMovements()
        RS->>RS: 遍历 ReschedulerPolicy 列表
        loop 每个 Policy
            RS->>PC: New(cache, config, ...)
            RS->>PC: SetCheckPolicies(detector)
            RS->>PC: SetCheckPolicies(algorithm)
            RS-->>PC: go Run(stopCh)
        end
        RS->>RS: <-stopCh 阻塞等待
    end
```

**核心职责**:
- 管理集群状态缓存（`ReschedulerCache`）
- 初始化并运行所有策略控制器
- 协调 Movement 的生命周期
- 集成 Godel Scheduler 的 Filter/Score 插件用于节点适配验证

### 4.2 Policy Controller（策略控制器）

**文件**: `pkg/godel-rescheduler/policycontroller/policycontroller.go`

每个 `ReschedulerPolicy` 配置对应一个独立的 PolicyController。PolicyController 是重调度的执行核心。

```mermaid
%%{init: {'theme': 'base', 'themeVariables': { 'primaryColor': '#E8F4FD', 'primaryTextColor': '#1a1a2e', 'primaryBorderColor': '#4A90D9', 'lineColor': '#4A90D9', 'background': '#FAFBFC' }}}%%
flowchart TB
    subgraph TRIGGER["触发方式（四选一或组合）"]
        T1["Periodic<br/>定时周期"]
        T2["Signal<br/>Unix 信号<br/>如 SIGUSR2"]
        T3["HTTP<br/>POST /trigger"]
        T4["Cronjob<br/>cron 定时任务"]
    end

    TRIGGER --> LOCK["获取 reschedLock 互斥锁"]
    LOCK --> SYNC["syncSnapshot()<br/>同步集群快照"]
    SYNC --> DETECT["detect()<br/>运行 Detector Plugin"]
    DETECT -->|DetectorResult| RESCHED["reschedule()<br/>运行 Algorithm Plugin"]
    RESCHED -->|PodMovement Map| CHECK["checkMovementItems()<br/>PolicyStoreSyncer 校验"]
    CHECK --> ASSUME["assumeInCache()<br/>在缓存中预占位"]
    ASSUME --> MOVE["makeMovements()<br/>生成 Movement CRD 并驱逐 Pod"]

    DETECT -->|无需重调度| DONE["结束本轮"]
    RESCHED -->|失败率超限| DONE
    CHECK -->|校验不通过| DONE

    style TRIGGER fill:#FFF3E0,stroke:#E65100,stroke-width:1px
    style LOCK fill:#FFEBEE,stroke:#C62828,stroke-width:1px
    style SYNC fill:#E3F2FD,stroke:#1565C0,stroke-width:1px
    style DETECT fill:#E8F5E9,stroke:#2E7D32,stroke-width:1px
    style RESCHED fill:#F3E5F5,stroke:#6A1B9A,stroke-width:1px
    style CHECK fill:#FFF9C4,stroke:#F57F17,stroke-width:1px
    style ASSUME fill:#E0F7FA,stroke:#00695C,stroke-width:1px
    style MOVE fill:#FCE4EC,stroke:#AD1457,stroke-width:1px
```

**执行阶段**:

| 阶段 | 方法 | 说明 |
|------|------|------|
| 1. 快照同步 | `syncSnapshot()` | 将 K8s 集群最新状态同步到本地快照 |
| 2. 检测 | `detect()` | 调用 DetectorPlugin 找出需要重调度的节点/Pod |
| 3. 重调度 | `reschedule()` | 调用 AlgorithmPlugin 计算 Pod 迁移目标，通过 Scheduler Filter 验证可行性 |
| 4. 策略校验 | `checkMovementItems()` | 运行 PolicyStoreSyncer 插件进行 Throttle/PDB/Protection 等约束校验 |
| 5. 缓存预占 | `assumeInCache()` | 在缓存中标记 Pod 将被迁移，避免重复调度 |
| 6. 执行迁移 | `makeMovements()` | 创建 Movement CRD → 等待 Scheduler 确认 → 驱逐 Pod |

### 4.3 Plugin Framework（插件框架）

**文件**: `pkg/godel-rescheduler/framework/api/interface.go`

框架定义了三种插件接口，形成 **检测→算法→约束检查** 的流水线：

```mermaid
%%{init: {'theme': 'base', 'themeVariables': { 'primaryColor': '#E8F4FD', 'primaryTextColor': '#1a1a2e', 'primaryBorderColor': '#4A90D9', 'lineColor': '#4A90D9', 'background': '#FAFBFC' }}}%%
classDiagram
    class DetectorPlugin {
        <<interface>>
        +Name() string
        +Detect(ctx) DetectorResult, error
    }

    class AlgorithmPlugin {
        <<interface>>
        +Name() string
        +Reschedule(ctx, DetectorResult) RescheduleResult, error
    }

    class PolicyStoreSyncerPlugin {
        <<interface>>
        +Name() string
        +SyncPolicyStore(ctx, Snapshot) PolicyStore
    }

    class ReschedulerFrameworkHandle {
        <<interface>>
        +FindNodesThatFitPod(ctx, pod, nodes)
        +AssumePod(pod, node, storeType)
        +RemovePod(pod, storeType)
        +CheckMovementItem(prev, target, pod, storeType)
        +GetNodeInfo(nodeName)
        +NodeInfosInScope()
        +SetSnapshot(snapshot)
        +GeneratePluginRegistryMap()
    }

    class DetectorResult {
        +Nodes []NodeStatus
    }

    class RescheduleResult {
        +PodMovements []PodMovement
    }

    class PodMovement {
        +PreviousNode string
        +TargetNode string
        +Pod *v1.Pod
    }

    DetectorPlugin ..> DetectorResult : 产出
    AlgorithmPlugin ..> RescheduleResult : 产出
    RescheduleResult *-- PodMovement
    DetectorResult *-- NodeStatus
    DetectorPlugin --> ReschedulerFrameworkHandle : 使用
    AlgorithmPlugin --> ReschedulerFrameworkHandle : 使用
    PolicyStoreSyncerPlugin --> ReschedulerFrameworkHandle : 使用
```

### 4.4 内置插件

| 插件名 | 实现接口 | 功能说明 |
|--------|---------|---------|
| **BinPacking** | Detector + Algorithm + PolicyStoreSyncer | 装箱优化：检测资源利用率低于阈值的节点，将其 Pod 合并迁移到利用率更高的节点 |
| **Throttle** | PolicyStoreSyncer | 对单个 Pod 的迁移频率进行限流控制 |
| **GroupThrottle** | PolicyStoreSyncer | 对同一组（OwnerReference）Pod 整体进行限流 |
| **Protection** | PolicyStoreSyncer | 保护标记了特定 annotation 的 Pod 不被驱逐 |
| **PDBChecker** | PolicyStoreSyncer | 确保 Pod 迁移遵守 PodDisruptionBudget 约束 |
| **PendingChecker** | PolicyStoreSyncer | 检查有无已 Pending 的 Pod，避免产生更多 Pending |

**BinPacking 算法流程**:

```mermaid
%%{init: {'theme': 'base', 'themeVariables': { 'primaryColor': '#E8F4FD', 'primaryTextColor': '#1a1a2e', 'primaryBorderColor': '#4A90D9', 'lineColor': '#4A90D9', 'background': '#FAFBFC' }}}%%
flowchart LR
    A["遍历集群所有节点"] --> B{"资源利用率 ≤ 阈值?"}
    B -->|是| C["标记为待迁出节点"]
    B -->|否| D["跳过"]
    C --> E["遍历节点上的 Pod"]
    E --> F["FindNodesThatFitPod<br/>筛选可接收节点"]
    F --> G["选择利用率最高<br/>且满足约束的目标节点"]
    G --> H["生成 PodMovement"]

    style A fill:#E3F2FD,stroke:#1565C0
    style B fill:#FFF3E0,stroke:#E65100
    style C fill:#FFEBEE,stroke:#C62828
    style F fill:#E8F5E9,stroke:#2E7D32
    style G fill:#F3E5F5,stroke:#6A1B9A
    style H fill:#E0F7FA,stroke:#00695C
```

### 4.5 Cache 层

**文件**: `pkg/godel-rescheduler/cache/cache.go`

```mermaid
%%{init: {'theme': 'base', 'themeVariables': { 'primaryColor': '#E8F4FD', 'primaryTextColor': '#1a1a2e', 'primaryBorderColor': '#4A90D9', 'lineColor': '#4A90D9', 'background': '#FAFBFC' }}}%%
flowchart TB
    subgraph EVENTS["Kubernetes Watch Events"]
        E1["Pod Add/Update/Delete"]
        E2["Node Add/Update/Delete"]
        E3["PVC/PDB/NMNode/CNR"]
    end

    subgraph CACHE["ReschedulerCache"]
        SC["Godel SchedulerCache<br/>节点/Pod/PDB 等核心状态"]
        SS["CommonStoresSwitch<br/>自定义存储管理"]
        subgraph STORES["Common Stores"]
            PPS["PendingPodStore"]
            TS["ThrottleStore"]
        end
    end

    subgraph SNAP["Snapshot Pool (size=5)"]
        S1["Snapshot #1"]
        S2["Snapshot #2"]
        S3["..."]
        S4["Snapshot #5"]
    end

    subgraph SNAP_DETAIL["ReschedulingSnapshot 结构"]
        SchSnap["SchedulerSnapshot<br/>节点信息/资源状态"]
        DetStore["DetectorStore<br/>检测阶段专用"]
        AlgStore["AlgorithmStore<br/>算法阶段专用"]
        PolicyStores["PolicyStores<br/>Throttle/PDB/Protection"]
    end

    EVENTS --> CACHE
    SC --> SNAP
    SS --> SNAP
    SNAP --> SNAP_DETAIL
    SNAP_DETAIL --> PC["PolicyController 使用"]

    style EVENTS fill:#FFF3E0,stroke:#E65100,stroke-width:1px
    style CACHE fill:#E3F2FD,stroke:#1565C0,stroke-width:1px
    style SNAP fill:#E8F5E9,stroke:#2E7D32,stroke-width:1px
    style SNAP_DETAIL fill:#F3E5F5,stroke:#6A1B9A,stroke-width:1px
```

**设计要点**:
- **ReschedulerCache** 包装了 Godel Scheduler 的 `SchedulerCache`，复用节点/Pod/PDB 等核心数据结构
- **快照池**: 维护 5 个 `ReschedulingSnapshot` 实例，避免并发策略执行时的锁竞争
- **存储分离**: Detector 阶段和 Algorithm 阶段使用独立存储（`DetectorStore`/`AlgorithmStore`），确保各阶段互不干扰
- **PolicyStore**: 每个 PolicyStoreSyncer 插件可注入自己的存储到快照中

### 4.6 Movement 生命周期

```mermaid
%%{init: {'theme': 'base', 'themeVariables': { 'primaryColor': '#E8F4FD', 'primaryTextColor': '#1a1a2e', 'primaryBorderColor': '#4A90D9', 'lineColor': '#4A90D9', 'background': '#FAFBFC' }}}%%
sequenceDiagram
    participant PC as PolicyController
    participant GEN as Generator
    participant API as K8s APIServer
    participant GS as Godel Scheduler
    participant Node as Kubelet/Node

    PC->>GEN: 构建 Pod 依赖关系 (Relations)
    GEN->>GEN: PDB 前置检查
    GEN->>GEN: 拆分为合规批次

    loop 每个 Movement 批次
        PC->>API: 创建 Movement CRD
        API-->>GS: Scheduler Watch 到 Movement
        GS->>API: 更新 Movement.status.notifiedSchedulers
        PC->>PC: checkMovementCatched()<br/>确认所有 Scheduler 实例已接收
        PC->>Node: 并行驱逐 Pod (Eviction API)
        Node-->>API: Pod 被删除
        GS->>API: 按 Movement.recommendedNodes<br/>将新 Pod 调度到推荐节点
    end

    PC->>API: 回收旧 Movement (CleanMovements)
```

**Movement CRD 结构**:
```
Movement
├── spec
│   ├── creator: "BinPacking"       # 创建者插件名
│   ├── generation: 3               # 世代标记
│   └── deletedTasks: []TaskInfo    # 需要驱逐的 Pod 列表
└── status
    ├── notifiedSchedulers: []       # 已确认的 Scheduler 实例
    └── owners: []Owner              # 按 Owner 分组的迁移建议
        ├── owner: ReplicaSet/xxx
        └── recommendedNodes:
            ├── node: "node-01"
            ├── desiredPodCount: 2
            └── actualPods: [...]    # 调度器实际放置的 Pod
```

### 4.7 配置系统

**文件**: `pkg/godel-rescheduler/apis/config/config.go`

```mermaid
%%{init: {'theme': 'base', 'themeVariables': { 'primaryColor': '#E8F4FD', 'primaryTextColor': '#1a1a2e', 'primaryBorderColor': '#4A90D9', 'lineColor': '#4A90D9', 'background': '#FAFBFC' }}}%%
classDiagram
    class GodelReschedulerConfiguration {
        +LeaderElection
        +ClientConnection
        +HealthzBindAddress
        +MetricsBindAddress
        +Profile *ReschedulerProfile
    }

    class ReschedulerProfile {
        +Name string
        +PSM *string
        +Tracer *string
        +ReschedulerPolicyConfigs []ReschedulerPolicy
    }

    class ReschedulerPolicy {
        +PolicyTrigger *PolicyTrigger
        +Detector DetectorConfig
        +Algorithm AlgorithmConfig
        +Scope map~string,string~
        +FailureRatioThreshold *float64
    }

    class PolicyTrigger {
        +CronjobTriggers []CronjobTrigger
        +Port *int
        +Period *string
        +Signal *int
    }

    class DetectorConfig {
        +Name string
        +Args RawExtension
        +DetectorTrigger *PolicyTrigger
        +CheckPolicies []string
    }

    class AlgorithmConfig {
        +Name string
        +Args RawExtension
        +CheckPolicies []string
    }

    GodelReschedulerConfiguration *-- ReschedulerProfile
    ReschedulerProfile *-- ReschedulerPolicy
    ReschedulerPolicy *-- PolicyTrigger
    ReschedulerPolicy *-- DetectorConfig
    ReschedulerPolicy *-- AlgorithmConfig
    DetectorConfig *-- PolicyTrigger
```

---

## 5. 组件间关系总览

```mermaid
%%{init: {'theme': 'base', 'themeVariables': { 'primaryColor': '#E8F4FD', 'primaryTextColor': '#1a1a2e', 'primaryBorderColor': '#4A90D9', 'lineColor': '#4A90D9', 'background': '#FAFBFC' }}}%%
flowchart TB
    subgraph EXTERNAL["外部依赖"]
        KAS["K8s API Server"]
        GSched["Godel Scheduler<br/>(Dispatcher+Scheduler+Binder)"]
        Katalyst["Katalyst<br/>节点资源增强"]
    end

    subgraph CORE["Rescheduler 核心"]
        direction TB
        RS["Rescheduler<br/>主协调器"]
        RC["ReschedulerCache"]
        EH["EventHandler"]
    end

    subgraph POLICY["策略层"]
        direction TB
        PCfg["PolicyConfig<br/>策略配置解析"]
        PC["PolicyController<br/>策略执行"]
        MC["MovementController<br/>迁移执行"]
    end

    subgraph FRAMEWORK["框架层"]
        direction TB
        REG["Plugin Registry<br/>插件注册表"]
        RFH["FrameworkHandle<br/>框架句柄"]
        SNP["SnapshotLister<br/>快照管理"]
    end

    subgraph PLUGIN_LAYER["插件层"]
        direction LR
        DET["Detector<br/>检测"]
        ALG["Algorithm<br/>算法"]
        PSS2["PolicyStoreSyncer<br/>约束检查"]
    end

    RS -->|"创建"| PC
    RS -->|"管理"| RC
    RS -->|"注册"| EH
    RS -->|"使用"| REG

    EH -->|"更新"| RC
    RC -->|"生成"| SNP
    SNP -->|"提供给"| PC

    PCfg -->|"配置"| PC
    PC -->|"调用"| DET
    PC -->|"调用"| ALG
    PC -->|"校验"| PSS2
    PC -->|"委托"| MC

    RFH -->|"桥接"| PLUGIN_LAYER
    MC -->|"CRUD"| KAS

    KAS -->|"Watch"| EH
    KAS -.->|"Movement"| GSched
    Katalyst -.->|"CNR"| EH

    style EXTERNAL fill:#E8F5E9,stroke:#2E7D32,stroke-width:2px
    style CORE fill:#E3F2FD,stroke:#1565C0,stroke-width:2px
    style POLICY fill:#FFF3E0,stroke:#E65100,stroke-width:2px
    style FRAMEWORK fill:#F3E5F5,stroke:#6A1B9A,stroke-width:2px
    style PLUGIN_LAYER fill:#FCE4EC,stroke:#AD1457,stroke-width:2px
```

---

## 6. 与 Kubernetes Scheduler 和 Volcano 的对比分析

### 6.1 调度架构对比

```mermaid
%%{init: {'theme': 'base', 'themeVariables': { 'primaryColor': '#E8F4FD', 'primaryTextColor': '#1a1a2e', 'primaryBorderColor': '#4A90D9', 'lineColor': '#4A90D9', 'background': '#FAFBFC' }}}%%
flowchart LR
    subgraph K8S_ARCH["Kubernetes 默认调度器"]
        direction TB
        KS["kube-scheduler<br/>(单体)"]
        KD["Descheduler<br/>(独立项目,非内置)"]
        KS -.->|"无内置协作"| KD
    end

    subgraph VOLCANO_ARCH["Volcano"]
        direction TB
        VC["Volcano Controller"]
        VS["Volcano Scheduler<br/>(替换 kube-scheduler)"]
        VC --> VS
    end

    subgraph GODEL_ARCH["Godel 统一调度"]
        direction TB
        GD["Dispatcher<br/>分发器"]
        GS2["Scheduler × N<br/>多实例调度"]
        GB["Binder<br/>绑定器"]
        GR["Rescheduler<br/>重调度器"]
        GD --> GS2
        GS2 --> GB
        GR -.->|"Movement CRD"| GS2
    end

    style K8S_ARCH fill:#FFEBEE,stroke:#C62828,stroke-width:2px
    style VOLCANO_ARCH fill:#FFF3E0,stroke:#E65100,stroke-width:2px
    style GODEL_ARCH fill:#E8F5E9,stroke:#2E7D32,stroke-width:2px
```

### 6.2 详细对比表

| 维度 | Kubernetes 默认调度器 | Volcano | Godel (含 Rescheduler) |
|------|---------------------|---------|----------------------|
| **架构模型** | 单体调度器 + 可选 Descheduler | 集中式调度器（替换 kube-scheduler） | 两级调度：Dispatcher → Scheduler × N → Binder |
| **扩展性** | Scheduling Framework 插件 | Plugin 机制 + Actions/Plugins | 调度 + 重调度双插件框架 |
| **多实例** | 不支持（单实例瓶颈） | 不支持 | 原生多 Scheduler 实例 |
| **重调度** | 依赖外部 Descheduler 项目 | 无内置重调度 | **内置 Rescheduler，通过 Movement CRD 协调** |
| **调度-重调度协作** | 无协作，Descheduler 驱逐后随机调度 | N/A | **Movement CRD 传递推荐节点，Scheduler 优先放置** |
| **批处理/Gang** | 不支持 | 核心能力：Gang Scheduling | 通过 PodGroup CRD 支持 |
| **队列管理** | 无 | Queue + PodGroup | Dispatcher 层分发 |
| **资源公平性** | 无 | Proportion / DRF 等 | Dispatcher 层策略 |
| **PDB 感知** | Descheduler 部分支持 | 无 | **Rescheduler 内置 PDB 前置检查 + 批次拆分** |
| **迁移安全性** | Descheduler 仅驱逐，不保证去向 | N/A | **Movement 指定目标节点 + Scheduler 确认后才驱逐** |
| **限流控制** | 无 | 无 | **内置 Throttle/GroupThrottle 插件** |
| **适用规模** | 中小集群 (< 5K 节点) | 中等集群 | **超大规模集群 (字节跳动万级节点)** |

### 6.3 Godel Rescheduler 的核心优势

#### 1. 调度-重调度闭环协作

```mermaid
%%{init: {'theme': 'base', 'themeVariables': { 'primaryColor': '#E8F4FD', 'primaryTextColor': '#1a1a2e', 'primaryBorderColor': '#4A90D9', 'lineColor': '#4A90D9', 'background': '#FAFBFC' }}}%%
flowchart LR
    subgraph DESCHEDULER["K8s Descheduler 模式"]
        D1["Descheduler 驱逐 Pod"] --> D2["Pod 变为 Pending"]
        D2 --> D3["kube-scheduler<br/>随机调度"]
        D3 --> D4["可能调度回原节点<br/>或不理想的节点"]
    end

    subgraph GODEL_MODE["Godel Rescheduler 模式"]
        G1["Rescheduler 计算<br/>最优目标节点"] --> G2["创建 Movement CRD<br/>含推荐节点"]
        G2 --> G3["Scheduler 确认接收"]
        G3 --> G4["驱逐 Pod"]
        G4 --> G5["Scheduler 优先将 Pod<br/>调度到推荐节点"]
    end

    style DESCHEDULER fill:#FFEBEE,stroke:#C62828,stroke-width:1px
    style GODEL_MODE fill:#E8F5E9,stroke:#2E7D32,stroke-width:1px
```

这是 Godel 相对于 K8s Descheduler **最大的架构优势**。传统 Descheduler 只能"先驱逐再祈祷"，而 Godel Rescheduler 通过 Movement CRD 实现了**确定性迁移**。

#### 2. 安全的迁移保障机制

- **多层校验**: Detector → Algorithm → PolicyStoreSyncer → Scheduler Filter，四层验证确保迁移可行
- **PDB 感知批次拆分**: 先通过 PDB Checker 验证合规，再按批次逐步执行，避免一次性驱逐过多 Pod
- **失败率阈值**: `failureRatioThreshold` 配置，当迁移失败比例超限时自动终止当前批次
- **Scheduler 确认机制**: `checkMovementCatched()` 确保所有 Scheduler 实例都接收到 Movement 后才开始驱逐
- **Throttle / GroupThrottle**: 防止短时间内对同一 Pod 或同一组 Pod 频繁迁移

#### 3. 插件化扩展架构

与 K8s Scheduling Framework 类似的插件化思路，但专为重调度场景设计：
- **DetectorPlugin**: 可插拔的检测策略（当前内置 BinPacking，可扩展自定义策略）
- **AlgorithmPlugin**: 可插拔的调度算法
- **PolicyStoreSyncerPlugin**: 可插拔的约束检查策略
- 支持 **out-of-tree** 插件注册

### 6.4 各方案适用场景对比

```mermaid
%%{init: {'theme': 'base', 'themeVariables': { 'primaryColor': '#E8F4FD', 'primaryTextColor': '#1a1a2e', 'primaryBorderColor': '#4A90D9', 'lineColor': '#4A90D9', 'background': '#FAFBFC' }}}%%
quadrantChart
    title 调度系统适用场景分析
    x-axis "在线服务" --> "批处理/AI"
    y-axis "小规模" --> "超大规模"
    quadrant-1 "Godel 最适合"
    quadrant-2 "Godel 适合"
    quadrant-3 "K8s 默认适合"
    quadrant-4 "Volcano 适合"
    "K8s Scheduler": [0.3, 0.25]
    "K8s + Descheduler": [0.35, 0.35]
    "Volcano": [0.75, 0.45]
    "Godel (无Rescheduler)": [0.6, 0.7]
    "Godel + Rescheduler": [0.5, 0.85]
```

| 场景 | 推荐方案 | 原因 |
|------|---------|------|
| 小规模在线服务 | K8s 默认调度器 | 简单，社区支持广 |
| 中规模需重调度 | K8s + Descheduler | 成熟方案，社区活跃 |
| AI/大数据批处理 | Volcano | Gang Scheduling 核心优势 |
| 超大规模混合负载 | **Godel + Rescheduler** | 多实例调度 + 智能重调度闭环 |
| 需要精准 Pod 迁移 | **Godel + Rescheduler** | Movement CRD 确定性迁移 |

### 6.5 Godel Rescheduler 的局限性

1. **生态成熟度**: 相比 K8s 默认调度器和 Volcano，Godel 社区生态尚在发展初期
2. **部署复杂度**: 需要部署完整的 Godel 栈（Dispatcher + Scheduler + Binder + Rescheduler），运维成本高
3. **强耦合**: Rescheduler 深度依赖 Godel Scheduler 的 Cache/Framework/API，无法独立使用
4. **内置策略有限**: 目前仅内置 BinPacking 一种检测+算法插件，其它场景需自行开发
5. **Feature Gate 依赖**: 需要 Godel 全链路开启 `SupportRescheduling=true`

---

## 7. 总结

Godel Rescheduler 的核心设计理念是**将重调度从"被动驱逐"升级为"主动协调迁移"**。通过 Movement CRD 建立了调度器与重调度器之间的通信协议，实现了传统 Descheduler 无法达成的**确定性 Pod 迁移**。

其分层架构（Cache → Framework → Plugin → PolicyController → Movement）设计清晰，扩展性良好，特别适合超大规模 Kubernetes 集群中对资源利用率优化和 Pod 稳定性有高要求的场景。
