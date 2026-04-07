package com.example.kafka_producer_example.service;

import com.example.kafka_producer_example.dto.Customer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
public class KafkaMessagePublisher {

    @Autowired
    private KafkaTemplate<String, Object> template;

    public void sendMessageToTopic(String message){
//        CompletableFuture<SendResult<String, Object>> future = template.send("emp-topic1",4,null, message);
//        future.whenComplete((result, ex) -> {
//            if (ex == null) {
//                System.out.println("Sent message=[" + message + "] with offset=[" + result.getRecordMetadata().offset() + "]");
//            } else {
//                System.out.println("Unable to send message=[" + message + "] due to : " + ex.getMessage());
//            }
//        });
        template.send("partition-topic",4,null, "Hi");
        template.send("partition-topic",3,null, "this");
        template.send("partition-topic",3,null, "is");
        template.send("partition-topic",3,null, "harish");
        template.send("partition-topic",0,null, "hello");
        template.send("partition-topic",2,null, "my");
        template.send("partition-topic",1,null, "name");

    }

    public void sendEventsToTopic(Customer customer){
       try{
        CompletableFuture<SendResult<String, Object>> future = template.send("employee-topic1", customer);
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                System.out.println("Sent message=[" + customer.toString() + "] with offset=[" + result.getRecordMetadata().offset() + "]");
            } else {
                System.out.println("Unable to send message=[" + customer.toString() + "] due to : " + ex.getMessage());
            }
        });
    } catch (Exception ex) {
           System.out.println("Error :" +ex.getMessage());
       }}
}
