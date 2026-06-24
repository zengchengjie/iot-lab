package com.iot.processor.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * Redis 配置 —— 使用 Spring Data Redis + Lettuce
 * <p>
 * 连接配置已在 application.yml 中通过 spring.data.redis.* 设置，
 * 此处只需声明 StringRedisTemplate Bean 供业务代码使用。
 */
@Configuration
public class RedisConfig {

    @Bean
    public StringRedisTemplate stringRedisTemplate(RedisConnectionFactory connectionFactory) {
        return new StringRedisTemplate(connectionFactory);
    }
}
