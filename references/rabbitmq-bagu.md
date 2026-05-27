# RabbitMQ 的工作原理
<!-- 这是一张图片，ocr 内容为： -->
![](https://cdn.nlark.com/yuque/0/2026/png/57784341/1779880471460-0769da2c-32ba-4597-85ef-a3e73078af6c.png)

**一、整体角色**

+ **Producer（生产者）**：生产者是消息的发送方，负责**将消息发布到RabbitMQ的交换器**（Exchange）。
+ **Broker**：RabbitMQ服务器，负责接收和分发消息的应用
+ **VHost**： 是RabbitMQ中**虚拟主机**的概念，它类似于操作系统中的命名空间，用于**将RabbitMQ的资源进行隔离和分组**。每个VHost**拥有自己的交换器、队列、绑定和权限设置**，不同VHost之间的资源相互独立，互不干扰。VHost可以用于将不同的应用或服务进行隔离，以防止彼此之间的消息冲突和资源竞争。
+ **Exchange（交换器）**：交换器是消息的接收和路由中心，它**接收来自生产者的消息，并将消息路由到一个或多个与之绑定的队列（Queue）中**。
+ **Queue（队列）**：队列是消息的存储和消费地，它**保存着未被消费的消息**，等待消费者（Consumer）从队列中获取并处理消息。
+ **Binding（绑定）**：绑定是**交换器和队列**之间的关联关系，它定义了交换器将消息路由到哪些队列中。
+ **Consumer（消费者）**：消费者是消息的接收方，负责**从队列中获取消息，并进行处理和消费**。

**二、消息流转的关键一步：Exchange 怎么把消息路由到 Queue**

这是 RabbitMQ 区别于 Kafka 的精髓。生产者其实不直接发到队列，而是发到 Exchange，由 Exchange 根据 routing key 和 binding 规则分发到一个或多个 Queue。四种 Exchange 类型：

+ **Direct**：routing key 完全匹配，**点对点**常用。
+ **Topic**：routing key 按 . 分段，支持 * 和 # 通配，做发布订阅按主题分流。
+ **Fanout**：忽略 routing key，**广播**到所有绑定队列。
+ **Headers**：按 header 属性匹配，用得少。

**三、可靠性机制**

+ 生产端：开启 publisher confirm（broker 确认收到）+ mandatory + return（路由不到队列时回退），事务模式性能差一般不用。
+ Broker 端：Queue 持久化（durable）+ Message 持久化（deliveryMode=2）+ Exchange 持久化，三者缺一不可，否则重启丢消息。镜像队列 / Quorum Queue 解决单点故障。
+ 消费端：手动 ack（manual ack），处理成功再确认；失败可以 nack/reject + requeue，或者走死信队列（DLX）。

和 Kafka 对比：RabbitMQ 是"智能 broker + 笨消费者"，路由灵活、面向业务消息；Kafka 是"笨 broker + 智能消费者"，靠 offset 重放、面向日志和大吞吐。

# 消息积压怎么解决？
1. **加消费者：**单队列不动，水平扩消费者实例 + 调大 prefetch。适用于积压在十万级以内、消费者还没满负荷的场景。瓶颈在"消费能力不够"。
2. **临时 sharding：**写一个搬运工消费者，从原队列读出消息，按哈希分发到 N 个临时队列，每个队列各接一组消费者。适用于积压百万级、单队列出口本身已经成瓶颈、加消费者也救不了的场景。瓶颈在"队列出口太窄"。

# 怎么保证消息不丢？怎么保证一定被消费？
1. **生产者 -> Broker（发送阶段）**

**问题：** 消息发出去了，但 Broker 没收到怎么办？

**方案：开启 Confirm 机制（Publisher Confirms）**

+ Broker 成功收到消息后，会回调 `ack`，失败回调 `nack`
+ 收到 `nack` 或超时，生产者**重新发送**

注意：重试可能导致重复消息，消费者需做**幂等处理**

2. **Broker 自身（存储阶段）**

**问题：** 消息在队列里，Broker 宕机了怎么办？

**方案：持久化（Exchange + Queue + Message 三件套）**

```plain
// 1. 交换机持久化
channel.exchangeDeclare("myExchange", "direct", true); // durable=true

// 2. 队列持久化
channel.queueDeclare("myQueue", true, false, false, null); // durable=true

// 3. 消息持久化
AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
    .deliveryMode(2) // 2=持久化
    .build();
channel.basicPublish("myExchange", "myQueue", props, body);
```

注意：持久化≠100%不丢。消息写入磁盘前宕机仍会丢，可结合**镜像队列/仲裁队列**（Quorum Queue）提高可靠性

3. **Broker -> 消费者（消费阶段）**

**问题：**消息已投递，消费者处理到一半崩了怎么办？

**方案：关闭自动 ACK，改为手动 ACK**

+ 只有业务处理**成功后**才 ACK，Broker 才会删除消息
+ 未收到 ACK 的消息，消费者断连后会**重新投递**

即使我们做了上述操作，但还是无法做到100%不丢失，因为 MQ 的持久化过程是异步的。如果想要做到100%不丢失，就需要**引入本地消息表**，来**通过轮询的方式来进行消息重投**。

# 怎么防止重复消费？
通过**唯一消息 ID 和去重表**来保证幂等性。

每条消息携带**全局唯一**的`messageId`，消费前先去 Redis 查这个 Id 是否已经处理过，处理完后把 Id 存入去重表，第二次收到同一消息，发现 Id 已存在，直接跳过。

去重记录一般存在 Redis，并且要**设置过期时间，过期时间要覆盖住消息重复投递的最大时间窗口**。

# 怎么保证顺序消费？
**核心思路**：按业务 Key 路由到固定 Queue。同一业务实体的消息，永远路由到同一个 Queue，由同一个消费者处理。

+ 相同业务 Key（如同一用户ID、同一订单ID）的消息路由到**同一队列**
+ **每个队列对应一个消费者**，保证局部有序

```plain
订单A的消息 → hash(orderId) % 3 = 0 → Queue0 → 消费者0（串行）
订单B的消息 → hash(orderId) % 3 = 1 → Queue1 → 消费者1（串行）
订单C的消息 → hash(orderId) % 3 = 0 → Queue0 → 消费者0（串行）
```

```plain
// 生产者：按 orderId 取模，路由到固定队列
String orderId = order.getId();
int queueIndex = Math.abs(orderId.hashCode()) % QUEUE_COUNT;
String routingKey = "order.queue." + queueIndex;

channel.basicPublish("order.exchange", routingKey, props, body);
```

```plain
// 消费者：每个队列绑定一个独立消费者
for (int i = 0; i < QUEUE_COUNT; i++) {
    String queueName = "order.queue." + i;
    channel.basicConsume(queueName, false, new OrderConsumer());
}
```

# 消息消费失败的话，一般会怎么去处理？
消费失败的处理链路是：**重试 → 超限后进死信队列 → 对死信队列做兜底处理（告警/人工/补偿）**，层层兜底，确保消息不被静默丢失。

1. **重试**
    1. 消费失败后，MQ 或框架自动**重新投递**消息
    2. 一般会设置**最大重试次数**，避免无限重试
    3. 重试间隔通常会**指数递增**（1s → 2s → 4s），避免瞬间压垮下游
2. **死信队列**
    1. 超过最大重试次数后，消息不能直接丢弃
    2. 将消息转入**死信队列**
    3. 与正常业务队列隔离，不影响主流程
3. **对死信队列的后续处理**
    1. 人工介入排查
    2. 告警通知
    3. 自动补偿/回滚
    4. 定时重新投递

