package com.datasync.example.producer;

import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.ComponentScan;

/**
 * 启动生产者示例服务，并扫描示例公共模块中的鉴权、追踪与异常处理组件。
 *
 * @author yuan686
 */
@SpringBootApplication
@ComponentScan(basePackages = {"com.datasync.example.common", "com.datasync.example.producer"})
@MapperScan("com.datasync.example.producer.mapper")
public class ExampleProducerApplication {

    public static void main(String[] args) {
        SpringApplication application = new SpringApplication(ExampleProducerApplication.class);
        application.run(args);
    }
}
