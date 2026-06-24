package com.iot.gateway.netty;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Netty TCP 网关服务 —— 启动类
 * 绑定指定端口，使用 NIO 模型接收设备 TCP 连接
 */
@Component
public class GatewayServer {

    private static final Logger log = LoggerFactory.getLogger(GatewayServer.class);

    @Value("${netty.gateway.port:8888}")
    private int port;

    private final GatewayServerInitializer channelInitializer;

    /** Boss 线程组：处理 Accept 事件 */
    private EventLoopGroup bossGroup;
    /** Worker 线程组：处理 Read/Write 事件 */
    private EventLoopGroup workerGroup;

    public GatewayServer(GatewayServerInitializer channelInitializer) {
        this.channelInitializer = channelInitializer;
    }

    @PostConstruct
    public void start() throws InterruptedException {
        bossGroup = new NioEventLoopGroup(1);
        workerGroup = new NioEventLoopGroup();

        ServerBootstrap bootstrap = new ServerBootstrap();
        bootstrap.group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_BACKLOG, 128)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childHandler(channelInitializer);

        bootstrap.bind(port).sync();
        log.info("Netty TCP 网关已启动，监听端口：{}", port);
    }

    @PreDestroy
    public void stop() {
        log.info("正在关闭 Netty TCP 网关...");
        if (workerGroup != null) {
            workerGroup.shutdownGracefully();
        }
        if (bossGroup != null) {
            bossGroup.shutdownGracefully();
        }
        log.info("Netty TCP 网关已关闭");
    }
}
