package com.datasync.example.producer;

import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * 启动生产者示例服务。
 *
 * @author yuan686
 */
@SpringBootApplication
@MapperScan("com.datasync.example.producer.mapper")
public class ExampleProducerApplication {

    public static void main(String[] args) {
        SpringApplication application = new SpringApplication(ExampleProducerApplication.class);
        application.run(args);
    }
}
