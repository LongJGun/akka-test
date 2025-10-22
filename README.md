# Distributed Job Execution Platform (Akka 2.5.32)

该示例项目使用 **Java** 与 **Akka 2.5.32** 实现了一个分布式作业执行平台，涵盖以下服务：

- **作业调度服务（JobSchedulerService）**：仅与作业管理服务通信，触发作业拉取与调度。
- **作业管理服务（JobManagementService）**：从 MySQL 数据库（或内存模拟仓库）拉取待执行任务，与引擎管理服务通信获取可用的引擎执行服务，并将任务提交至该执行服务。
- **引擎管理服务（EngineManagementService）**：负责与资源管理服务交互申请资源，创建并维护引擎执行服务实例的生命周期。
- **引擎执行服务（EngineExecutionService）**：处理实际的作业执行逻辑，并与作业管理服务、引擎管理服务通信反馈执行结果与状态。
- **资源管理服务（ResourceManagementService）**：仅与引擎管理服务通信，请求与回收资源。

## 架构概览

服务之间的通信均通过 Akka Actor 完成，确保各模块解耦并满足题目约束：

```
JobSchedulerService -> JobManagementService -> EngineManagementService
EngineManagementService <-> ResourceManagementService
EngineManagementService <-> EngineExecutionService <-> JobManagementService
```

## 运行方式

1. 构建项目：

   ```bash
   mvn clean package
   ```

2. 运行示例：

   ```bash
   mvn exec:java -Dexec.mainClass="com.example.akkatest.Application"
   ```

### 使用真实 MySQL 数据库

设置以下环境变量后启动应用，作业管理服务将使用 MySQL 仓库：

- `MYSQL_URL`：JDBC 连接串，例如 `jdbc:mysql://localhost:3306/jobdb`
- `MYSQL_USER`：数据库用户名
- `MYSQL_PASSWORD`：数据库密码

默认情况下（未设置上述变量），应用会加载内存中的示例任务以便演示服务间通信流程。

## 代码结构

```
src/main/java/com/example/akkatest/
├── Application.java
├── domain
│   ├── Job.java
│   └── ResourceLease.java
├── repository
│   ├── InMemoryTaskRepository.java
│   ├── MySqlTaskRepository.java
│   ├── RepositoryException.java
│   └── TaskRepository.java
└── service
    ├── EngineExecutionService.java
    ├── EngineManagementService.java
    ├── JobManagementService.java
    ├── JobSchedulerService.java
    └── ResourceManagementService.java
```

该示例项目演示了如何使用 Akka 2.5.32 构建模块化的作业调度与执行平台，方便根据业务需求继续扩展。 
