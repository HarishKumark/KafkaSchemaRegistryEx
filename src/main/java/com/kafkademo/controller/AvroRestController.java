package com.kafkademo.controller;

import com.kafkademo.dto.Employee;
import com.kafkademo.producer.KafkaAvroProducer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class AvroRestController {

    @Autowired
    private KafkaAvroProducer kafkaAvroProducer;

    @PostMapping("/postdata")
    public String sendMsg(@RequestBody Employee employee) {
        kafkaAvroProducer.send(employee);
        return "Sent Successfully";
    }
}
