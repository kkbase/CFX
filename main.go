package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"CFX/amqp"
)

func main() {
	var (
		addr   = flag.String("addr", ":5672", "监听地址 (host:port)")
		credit = flag.Int("credit", 100, "接收者 credit 窗口")
		qsize  = flag.Int("qsize", 1000, "队列最大长度")
		debug  = flag.Bool("debug", false, "启用调试日志")
	)
	flag.Parse()

	broker := amqp.NewBroker(amqp.BrokerOptions{
		Addr:   *addr,
		Credit: *credit,
		QSize:  *qsize,
		Debug:  *debug,
	})

	// 处理系统信号
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigChan
		log.Println("收到关闭信号...")
		broker.Stop()
	}()

	if err := broker.Start(); err != nil {
		log.Fatalf("Broker 启动失败: %v", err)
	}
}
