# 到场 BeThere｜支持高并发的票务平台

BeThere 面向付费、无选座的场次。平台使用 Java 21、Spring Boot、MyBatis、MySQL、Redis 和 RocketMQ。场次、票价和库存以平台 MySQL 的提交记录为准。

## 在 WSL 启动平台

在仓库根目录使用远程同步脚本。WSL 副本位于 `~/voucherx-runner/src`，票务部署配置放在 `~/voucherx-runner/state/bethere`。先创建配置目录，将 [.env.example](.env.example) 复制为该目录下的 `.env`，填写本部署的独立密码，并将权限设为 600。

```bash
cd ~/voucherx-runner/src
state="$HOME/voucherx-runner/state/bethere"
docker compose --env-file "$state/.env" up -d --build --wait
mvn -B package
scripts/remote-test/run-bethere.sh
```

Compose 项目为 `bethere`，卷名由该项目单独生成。平台启动时通过 Flyway 在票务库建表。开发环境在新库创建主办方，并在外部配置给该主办方绑定凭据。

```properties
bethere.dev-auth.credentials[0].token=<主办方开发令牌>
bethere.dev-auth.credentials[0].role=organizer
bethere.dev-auth.credentials[0].organizer-id=101
```

## 场次发布

主办方凭 Bearer 令牌调用 `POST /api/organizer/sessions`。先在主办方表创建对应 ID。票价以分计，售票和入场窗口均含开始、不含结束。

```json
{"publishRequestNo":"opening-001","name":"周末演出","priceCents":18000,"totalQuantity":10,"bucketCount":3,"saleWindow":{"start":"2027-03-10T08:00:00Z","end":"2027-03-10T10:00:00Z"},"admissionWindow":{"start":"2027-03-10T09:00:00Z","end":"2027-03-10T11:00:00Z"}}
```

首次提交返回 201 和场次号。相同发布配置和原号可重放，返回 200 和同一场次号。

## 验证与历史

在 WSL 执行 `mvn -B test` 运行单元测试，`mvn -B verify` 同时运行组件测试。远程执行和回收入口见[远程测试指南](scripts/remote-test/README.md)。券版交接源码保存在 Git 提交 `8213fee`，原场实测见[历史评测索引](eval/README.md)。

## 购票与锁票

先在票务库创建 `audience_account` 并给开发凭据配置 `role=user` 和 `user-id`。平台使用 `bethere.redis.uri` 和 `bethere.mq.nameserver` 连接本部署。创建业务主题后启动 JVM。

```bash
docker compose --env-file "$state/.env" exec -T rocketmq-broker sh mqadmin updateTopic \
  -n rocketmq-namesrv:9876 -c BeThere -t BeThere_TicketWork
```

观众以 Bearer 凭据提交 `POST /api/sessions/{sessionId}/purchase-requests`，正文为 `{"requestId":"<首次发送前保存的 UUIDv4>"}`。收到 202 后按原号调用 `GET /api/purchase-requests/{requestId}`。锁票后可从 `order` 取得原单、来源桶、成交价和绝对付款截止。默认付款窗口为 10 分钟。入口按已受理待锁的积压调速，部署参数 `bethere.admission.mode=fixed` 可切换为固定速率。
