package com.solace.samples.spring.boot.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

@Configuration
@ConfigurationProperties(prefix = "solace")
@Getter
@Setter
public class SolaceConfigProperties {
    private String hostUrl ="http://localhost:8008";
    private String vpnName="default";
    private String userName="admin";
    private String password="admin";
    private String reconnectionAttempts;
    private String connectionRetriesPerHost;
    private String topicName="flight/boarding/fl1234/yow/ewr";
    private String topicName2="flight/boarding/fl1234/yow/ewr";
    private String queue = "queue";
    private String topicQueue = "solace";
}
