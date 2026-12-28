package com.datasync.example.consumer;

import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.ComponentScan;

/**
 * 启动消费者示例服务，并扫描示例公共模块中的鉴权、追踪与异常处理组件。
 *
 * @author yuan686
 */
@SpringBootApplication
@ComponentScan(basePackages = {"com.datasync.example.common", "com.datasync.example.consumer"})
@MapperScan("com.datasync.example.consumer.mapper")
public class ExampleConsumerApplication {

    public static void main(String[] args) {
        SpringApplication application = new SpringApplication(ExampleConsumerApplication.class);
        application.run(args);
    }
}
