// Package amqp 提供 AMQP 1.0 Broker 实现
package amqp

/*
#cgo darwin LDFLAGS: -L${SRCDIR}/../lib -lqpid-proton-core
#cgo darwin CFLAGS: -I${SRCDIR}/../include
#cgo linux LDFLAGS: -L${SRCDIR}/../lib -lqpid-proton-core
#cgo linux CFLAGS: -I${SRCDIR}/../include
#cgo windows LDFLAGS: -L${SRCDIR}/../lib -lqpid-proton-core
#cgo windows CFLAGS: -I${SRCDIR}/../include
*/
import "C"

import (
	"fmt"
	"log"
	"net"
	"sync"

	"github.com/apache/qpid-proton/go/pkg/amqp"
	"github.com/apache/qpid-proton/go/pkg/electron"
)

// Broker AMQP 1.0 Broker
type Broker struct {
	addr      string
	container electron.Container
	queues    *Queues
	acks      chan electron.Outcome
	sent      chan sentMessage
	credit    int
	debug     bool
	listener  net.Listener
	quit      chan struct{}
	wg        sync.WaitGroup
}

// sentMessage 记录已发送消息和对应队列
type sentMessage struct {
	msg   amqp.Message
	queue Queue
}

// Queues 队列集合
type Queues struct {
	queues map[string]Queue
	mu     sync.RWMutex
	size   int
}

// Queue 消息队列接口
type Queue interface {
	Push(amqp.Message)
	Pop() (interface{}, bool)
	Len() int
}

// MemoryQueue 内存队列实现
type MemoryQueue struct {
	messages chan amqp.Message
}

// NewMemoryQueue 创建内存队列
func NewMemoryQueue(size int) *MemoryQueue {
	return &MemoryQueue{
		messages: make(chan amqp.Message, size),
	}
}

// Push 推送消息
func (q *MemoryQueue) Push(msg amqp.Message) {
	select {
	case q.messages <- msg:
	default:
		log.Println("队列已满，消息丢弃")
	}
}

// Pop 弹出消息
func (q *MemoryQueue) Pop() (interface{}, bool) {
	select {
	case msg := <-q.messages:
		return msg, true
	default:
		return nil, false
	}
}

// Len 返回队列长度
func (q *MemoryQueue) Len() int {
	return len(q.messages)
}

// NewQueues 创建队列集合
func NewQueues(size int) *Queues {
	return &Queues{
		queues: make(map[string]Queue),
		size:   size,
	}
}

// Get 获取或创建队列
func (qs *Queues) Get(name string) Queue {
	qs.mu.Lock()
	defer qs.mu.Unlock()

	if q, ok := qs.queues[name]; ok {
		return q
	}

	q := NewMemoryQueue(qs.size)
	qs.queues[name] = q
	log.Printf("创建队列: %s", name)
	return q
}

// BrokerOptions Broker 配置选项
type BrokerOptions struct {
	Addr   string
	Credit int
	QSize  int
	Debug  bool
}

// DefaultBrokerOptions 默认配置
var DefaultBrokerOptions = BrokerOptions{
	Addr:   ":5672",
	Credit: 100,
	QSize:  1000,
	Debug:  false,
}

// NewBroker 创建 Broker
func NewBroker(opts BrokerOptions) *Broker {
	return &Broker{
		addr:      opts.Addr,
		container: electron.NewContainer(fmt.Sprintf("broker[%v]", opts.Addr)),
		queues:    NewQueues(opts.QSize),
		acks:      make(chan electron.Outcome),
		sent:      make(chan sentMessage),
		credit:    opts.Credit,
		debug:     opts.Debug,
		quit:      make(chan struct{}),
	}
}

// Start 启动 Broker（阻塞）
func (b *Broker) Start() error {
	listener, err := net.Listen("tcp", b.addr)
	if err != nil {
		return err
	}
	b.listener = listener

	log.Printf("AMQP 1.0 Broker 监听于 %v", listener.Addr())

	// 处理确认
	go b.handleAcknowledgements()

	// 接受连接
	for {
		select {
		case <-b.quit:
			return nil
		default:
		}

		conn, err := b.container.Accept(listener)
		if err != nil {
			select {
			case <-b.quit:
				return nil
			default:
				log.Printf("接受连接失败: %v", err)
				continue
			}
		}

		b.wg.Add(1)
		c := &connection{broker: b, connection: conn}
		go func() {
			defer b.wg.Done()
			c.run()
		}()

		if b.debug {
			log.Printf("接受连接: %v", conn)
		}
	}
}

// Stop 停止 Broker
func (b *Broker) Stop() {
	close(b.quit)
	if b.listener != nil {
		b.listener.Close()
	}
	b.wg.Wait()
	log.Println("Broker 已停止")
}

// handleAcknowledgements 处理发送确认
func (b *Broker) handleAcknowledgements() {
	for outcome := range b.acks {
		if b.debug {
			log.Printf("消息确认: %v", outcome)
		}
		_ = outcome
	}
}

// connection 表示一个 AMQP 连接
type connection struct {
	broker     *Broker
	connection electron.Connection
}

// run 处理连接上的事件
func (c *connection) run() {
	for in := range c.connection.Incoming() {
		if c.broker.debug {
			log.Printf("incoming: %v", in)
		}

		switch in := in.(type) {
		case *electron.IncomingSender:
			s := in.Accept().(electron.Sender)
			go c.handleSender(s)

		case *electron.IncomingReceiver:
			in.SetPrefetch(true)
			in.SetCapacity(c.broker.credit)
			r := in.Accept().(electron.Receiver)
			go c.handleReceiver(r)

		default:
			in.Accept()
		}
	}

	if c.broker.debug {
		log.Printf("连接关闭: %v", c.connection)
	}
}

// handleReceiver 处理生产者发送的消息
func (c *connection) handleReceiver(receiver electron.Receiver) {
	queueName := receiver.Target()
	queue := c.broker.queues.Get(queueName)

	log.Printf("生产者连接到队列: %s", queueName)

	for {
		rm, err := receiver.Receive()
		if err != nil {
			log.Printf("接收消息失败: %v", err)
			return
		}

		if c.broker.debug {
			log.Printf("收到消息: %v", rm.Message.Body())
		}

		queue.Push(rm.Message)
		rm.Accept()
	}
}

// handleSender 处理消费者接收消息
func (c *connection) handleSender(sender electron.Sender) {
	queueName := sender.Target()
	queue := c.broker.queues.Get(queueName)

	log.Printf("消费者连接到队列: %s", queueName)

	for {
		msg, ok := queue.Pop()
		if !ok {
			continue
		}

		amqpMsg := msg.(amqp.Message)
		c.broker.sent <- sentMessage{msg: amqpMsg, queue: queue}
		sender.SendAsync(amqpMsg, c.broker.acks, nil)
	}
}
