package com.kafkademo.producer;

import com.kafkademo.dto.Employee;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;


@Service
public class KafkaAvroProducer {


    @Value("${topic.name}")
    private String topicName;

    @Autowired
    private KafkaTemplate<String, Employee> template;

    public void send(Employee employee) {
        CompletableFuture<SendResult<String, Employee>> send = template.send(topicName, UUID.randomUUID().toString(), employee);

        send.whenComplete(((stringEmployeeSendResult, throwable) -> {
            if (throwable == null) {
                System.out.println("successully sent " + employee + " with offset = " + stringEmployeeSendResult.getRecordMetadata().offset());
            } else {
                System.out.println("Failed to send due to " + throwable.getMessage());
            }
        }));
    }

}