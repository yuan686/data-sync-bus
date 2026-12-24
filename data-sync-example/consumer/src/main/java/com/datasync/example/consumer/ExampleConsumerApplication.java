package com.datasync.example.consumer;

import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * 启动消费者示例服务。
 *
 * @author yuan686
 */
@SpringBootApplication
@MapperScan("com.datasync.example.consumer.mapper")
public class ExampleConsumerApplication {

    public static void main(String[] args) {
        SpringApplication application = new SpringApplication(ExampleConsumerApplication.class);
        application.run(args);
    }
}
