package com.solace.samples.spring.boot.service.publisher;

import com.solace.messaging.MessagingService;
import com.solace.messaging.PersistentMessagePublisherBuilder;
import com.solace.messaging.config.MissingResourcesCreationConfiguration;
import com.solace.messaging.config.SolaceProperties;
import com.solace.messaging.config.profile.ConfigurationProfile;
import com.solace.messaging.publisher.*;
import com.solace.messaging.publisher.OutboundMessage;
import com.solace.messaging.publisher.OutboundMessageBuilder;
import com.solace.messaging.resources.Topic;
import com.solace.messaging.resources.TopicSubscription;
import com.solace.messaging.util.async.ExecutableMessageHandler;
import com.solace.samples.spring.boot.config.SolaceConfigProperties;
import com.solace.samples.spring.common.SensorReading;
import com.solacesystems.jcsmp.*;
import com.solace.messaging.resources.Queue;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import com.solacesystems.jms.SolConnectionFactory;
import com.solacesystems.jms.SolJmsUtility;
import com.solace.messaging.receiver.*;
import javax.jms.*;

import javax.annotation.PreDestroy;
import javax.jms.DeliveryMode;
import javax.jms.Message;
import javax.jms.Session;
import javax.jms.TextMessage;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

@Component
@Slf4j
public class SolacePublisher {

    @Autowired
    private SolaceConfigProperties configProperties;
    private DirectMessagePublisher publisher;
    private PersistentMessagePublisher publisher2;
    private DirectMessageReceiver receiver;
    private OutboundMessageBuilder messageBuilder;
    private MessagingService messagingService;
    private PersistentMessageReceiver persistentMessageReceiver;
    private TopicEndpoint topicEndpoint;

    @EventListener
    public void onApplicationEvent(final ApplicationReadyEvent applicationReadyEvent) throws InterruptedException {
        //1. Set up the properties including username, password, vpnHostUrl and other control parameters.
        final Properties properties = setupPropertiesForConnection();

        //2. Create the MessagingService object and establishes the connection with the Solace event broker
        messagingService = MessagingService.builder(ConfigurationProfile.V1).fromProperties(properties).build();
        messagingService.connect();  // This is a blocking connect action

        //3. Register event handlers and callbacks for connection error handling.
        setupConnectivityHandlingInMessagingService(messagingService);

        //4. Build and start the publisher object
        publisher = messagingService.createDirectMessagePublisherBuilder()
                .onBackPressureWait(1)
                .build();
        // can be called for ACL violations
        publisher.setPublishFailureListener(e -> System.out.println("### FAILED PUBLISH " + e));
        publisher.start();

        //3. Build and start the receiver object
        publisher2 = messagingService.createPersistentMessagePublisherBuilder()
                .build().start();

        //4. Build and start the publisher object
        receiver = messagingService.createDirectMessageReceiverBuilder().
                withSubscriptions(TopicSubscription.of(configProperties.getTopicName()))
                .build().start();

        persistentMessageReceiver = messagingService.createPersistentMessageReceiverBuilder()
                .build(Queue.durableExclusiveQueue(configProperties.getQueue()));

        // 2. Start the receiver
        persistentMessageReceiver.start();

        //4. Add topic subscriptions to the queue
            persistentMessageReceiver.addSubscription(TopicSubscription.of(configProperties.getTopicName2()));

        //4. Build the handler that will be executed for each incoming event
//        final MessageReceiver.MessageHandler messageHandler = buildMessageHandler();
//
//        //4. Build the handler that will be executed for each incoming event
        final MessageReceiver.MessageHandler messageHandler2 = buildMessageHandler2();

        //5. Receive events in an async/non-blocking manner
//        receiver.receiveAsync(messageHandler);

//        //5. Receive events in an async/non-blocking manner
        persistentMessageReceiver.receiveAsync(messageHandler2);

        //5. Build the messageBuilder instance
        messageBuilder = messagingService.messageBuilder();
    }

    private MessageReceiver.MessageHandler buildMessageHandler2() {
        return (
                inboundMessage -> {
            try {
                // Do something w/ the message
                final String payload = inboundMessage.getPayloadAsString();
                log.info("Processing persistent incoming payload :{} on topic :{}", payload, inboundMessage.getDestinationName());
                persistentMessageReceiver.ack(inboundMessage);


                // example if the message was bad (either format or failed to process)
                // send REJECT back to broker.  The broker will discard the message to DMQ if
                // configured
                //persistentMessageReceiver.settle(inboundMessage, Outcome.REJECTED);
            } catch (Exception ex) {
                // Error in processing of message, send NACK back to broker to attempt to send again
                log.error("Error in processing persistent inbound message ", ex);
            }
        }
        );
    }

    public void publishMessage(final SensorReading sensorReading) {
        try {
            String type ="jcsmp";

            if(type == "jms"){
                    JMS();
                    return;
                } else if(type == "java"){
                javaApi(sensorReading);
                return;
            } else if(type == "jcsmp"){
                JCSMP();
                return;
            }


        } catch (final RuntimeException runtimeException) {
            log.error("Error encountered while publishing event, exception :", runtimeException);
        } catch (JMSException e) {
            e.printStackTrace();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    public void javaApi(final SensorReading sensorReading){
        try {
            //Build the message according to business requirement
            final OutboundMessage message = messageBuilder.build(sensorReading.toString());  // binary payload message
            System.out.println((configProperties.getTopicName() + sensorReading.getSensorID()));
            publisher.publish(message, Topic.of((configProperties.getTopicName())));
            publisher2.publish(message, Topic.of((configProperties.getTopicName2())));
            log.info("Published SensorReading event :{} on topic : {}", sensorReading, (configProperties.getTopicName() + sensorReading.getSensorID()));

            System.out.println("Waiting for messages...");

            // Step 3: Receive messages synchronously
            InboundMessage message2 = receiver.receiveMessage(10000);  // Wait up to 10 seconds for a message
            if (message2 != null) {
                System.out.println("Received direct Message: " + message2.toString());
            } else {
                System.out.println("No direct messages received in the last 10 seconds...");
            }

        } catch (final RuntimeException runtimeException) {
            log.error("Error encountered while publishing event, exception :", runtimeException);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private static void setupConnectivityHandlingInMessagingService(final MessagingService messagingService) {
        messagingService.addServiceInterruptionListener(serviceEvent -> System.out.println("### SERVICE INTERRUPTION: " + serviceEvent.getCause()));
        messagingService.addReconnectionAttemptListener(serviceEvent -> System.out.println("### RECONNECTING ATTEMPT: " + serviceEvent));
        messagingService.addReconnectionListener(serviceEvent -> System.out.println("### RECONNECTED: " + serviceEvent));
    }

    private void JCSMP() throws Exception{
        String host = configProperties.getHostUrl();
        String vpnName = configProperties.getVpnName();
        String username =configProperties.getUserName();
        String password = configProperties.getPassword();

        final JCSMPProperties properties = new JCSMPProperties();
        properties.setProperty(JCSMPProperties.HOST, host);     // host:port
        properties.setProperty(JCSMPProperties.USERNAME, username); // client-username
        properties.setProperty(JCSMPProperties.VPN_NAME,  vpnName); // message-vpn
        properties.setProperty(JCSMPProperties.PASSWORD, password); // client-password
        final JCSMPSession session =  JCSMPFactory.onlyInstance().createSession(properties);
        session.connect();

        final com.solacesystems.jcsmp.Topic topic = JCSMPFactory.onlyInstance().createTopic("solace-jcsmp");

        String queueName = "queue4";
        final EndpointProperties endpointProps = new EndpointProperties();
        // set queue permissions to "consume" and access-type to "exclusive"
        endpointProps.setPermission(EndpointProperties.PERMISSION_CONSUME);
        endpointProps.setAccessType(EndpointProperties.ACCESSTYPE_EXCLUSIVE);
        // create the queue object locally
        final com.solacesystems.jcsmp.Queue queue = JCSMPFactory.onlyInstance().createQueue(queueName);
        // Actually provision it, and do not fail if it already exists
        session.provision(queue, endpointProps, JCSMPSession.FLAG_IGNORE_ALREADY_EXISTS);

        XMLMessageProducer prod = session.getMessageProducer(new JCSMPStreamingPublishCorrelatingEventHandler() {
            @Override
            public void responseReceivedEx(Object key) {
                System.out.println("Producer received topic response for msg: " + key.toString());
            }

            @Override
            public void handleErrorEx(Object key, JCSMPException cause, long timestamp) {
                System.out.printf("Producer received topic error for msg: %s@%s - %s%n", key.toString(), timestamp, cause);
            }
        });
        // Publish-only session is now hooked up and running!

        /** Anonymous inner-class for handling publishing events */
        final XMLMessageProducer prod2 = session.getMessageProducer(
                new JCSMPStreamingPublishCorrelatingEventHandler() {
                    @Override
                    public void responseReceivedEx(Object key) {
                        System.out.println("Producer received queue response for msg: " + key.toString());
                    }

                    @Override
                    public void handleErrorEx(Object key, JCSMPException cause, long timestamp) {
                        System.out.printf("Producer received queue error for msg: %s@%s - %s%n", key.toString(), timestamp, cause);
                    }
                });


        final CountDownLatch latch = new CountDownLatch(2); // used for synchronizing b/w threads

        /** Anonymous inner-class for MessageListener
         *  This demonstrates the async threaded message callback */
        final XMLMessageConsumer cons = session.getMessageConsumer(new XMLMessageListener() {
            @Override
            public void onReceive(BytesXMLMessage msg) {
                msg.getDestination();
                if (msg instanceof com.solacesystems.jcsmp.TextMessage) {
                    System.out.printf("TextMessage received topic: '%s'%n",
                            ((com.solacesystems.jcsmp.TextMessage)msg).getText());
                } else {
                    System.out.println("Message received topic.");
                }
                System.out.printf("Message Dump:%n%s%n",msg.dump());
                latch.countDown();  // unblock main thread
            }

            @Override
            public void onException(JCSMPException e) {
                System.out.printf("Consumer received exception: %s%n",e);
                latch.countDown();  // unblock main thread
            }
        });

        // Create a Flow be able to bind to and consume messages from the Queue.
        final ConsumerFlowProperties flow_prop = new ConsumerFlowProperties();
        flow_prop.setEndpoint(queue);
        flow_prop.setAckMode(JCSMPProperties.SUPPORTED_MESSAGE_ACK_CLIENT);

        EndpointProperties endpoint_props = new EndpointProperties();
        endpoint_props.setAccessType(EndpointProperties.ACCESSTYPE_EXCLUSIVE);

        final FlowReceiver cons2 = session.createFlow(new XMLMessageListener() {
            @Override
            public void onReceive(BytesXMLMessage msg) {
                if (msg instanceof com.solacesystems.jcsmp.TextMessage) {
                    System.out.printf("TextMessage received queue: '%s'%n", ((com.solacesystems.jcsmp.TextMessage) msg).getText());
                } else {
                    System.out.println("Message received queue.");
                }
                System.out.printf("Message Dump:%n%s%n", msg.dump());

                // When the ack mode is set to SUPPORTED_MESSAGE_ACK_CLIENT,
                // guaranteed delivery messages are acknowledged after
                // processing
                msg.ackMessage();
                latch.countDown(); // unblock main thread
            }

            @Override
            public void onException(JCSMPException e) {
                System.out.printf("Consumer received exception: %s%n", e);
                latch.countDown(); // unblock main thread
            }
        }, flow_prop, endpoint_props);

       session.addSubscription(topic);
        cons.start();
        cons2.start();

        com.solacesystems.jcsmp.TextMessage msg = JCSMPFactory.onlyInstance().createMessage(com.solacesystems.jcsmp.TextMessage.class);
        final String text = "Hello from topic";
        msg.setText(text);
        prod.send(msg,topic);
        System.out.println("sent solace topic message");

        com.solacesystems.jcsmp.TextMessage msg2 = JCSMPFactory.onlyInstance().createMessage(com.solacesystems.jcsmp.TextMessage.class);
        msg2.setDeliveryMode(com.solacesystems.jcsmp.DeliveryMode.PERSISTENT);
        final String text2 = "Hello from queue";
        msg2.setText(text2);
        msg2.setCorrelationKey(msg2);  // correlation key for receiving ACKs
        // Send message directly to the queue
        prod2.send(msg2, queue);
        System.out.println("sent solace queue message");

        try {
            latch.await(); // block here until message received, and latch will flip
        } catch (InterruptedException e) {
            System.out.println("I was awoken while waiting");
        }
        // Close consumer
        cons.close();

        session.closeSession();
    }

    private void JMS() throws Exception {
        String host = configProperties.getHostUrl();
        String vpnName = configProperties.getVpnName();
        String username =configProperties.getUserName();
        String password = configProperties.getPassword();

        System.out.printf("JMS is connecting to Solace messaging at %s...%n", host);

        // Programmatically create the connection factory using default settings
        SolConnectionFactory connectionFactory = SolJmsUtility.createConnectionFactory();
        connectionFactory.setHost(host);
        connectionFactory.setVPN(vpnName);
        connectionFactory.setUsername(username);
        connectionFactory.setPassword(password);

        // Enables persistent queues or topic endpoints to be created dynamically
        // on the router, used when Session.createQueue() is called below
        connectionFactory.setDynamicDurables(true);

        // Create connection to the Solace router
        Connection connection = connectionFactory.createConnection();

        // Create a non-transacted, auto ACK session.
        Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);

        // Create the queue programmatically and the corresponding router resource
        // will also be created dynamically because DynamicDurables is enabled.
        String QUEUE_NAME ="queue3";
        javax.jms.Queue queue = session.createQueue(QUEUE_NAME);
       // queue.getQueueName()

        String TOPIC_NAME = "solace-jms";
        // Create the publishing topic programmatically
        javax.jms.Topic topic = session.createTopic(TOPIC_NAME);

        // Latch used for synchronizing between threads
        final CountDownLatch latch = new CountDownLatch(2);

        // Create the message producer for the created topic
        MessageProducer messageProducer2 = session.createProducer(topic);

        // Create the message producer for the created queue
        MessageProducer messageProducer = session.createProducer(queue);

        MessageConsumer messageConsumer2 = session.createConsumer(topic);

        // Use the anonymous inner class for receiving messages asynchronously
        messageConsumer2.setMessageListener(new MessageListener() {
            @Override
            public void onMessage(Message message) {
                try {
                    //message.getJMSDestination();
                    if (message instanceof TextMessage) {
                        System.out.printf("TextMessage received: '%s'%n", ((TextMessage) message).getText());
                    } else {
                        System.out.println("Message received.");
                    }
                    System.out.println(messageConsumer2.getClass().getName().toString());
                    System.out.printf("Message Content:%n%s%n", SolJmsUtility.dumpMessage(message));
                    latch.countDown(); // unblock the main thread
                } catch (JMSException ex) {
                    System.out.println("Error processing incoming message.");
                    ex.printStackTrace();
                }
            }
        });

        // Start receiving messages
        connection.start();

        // Create a text message.
        TextMessage message = session.createTextMessage("Hello from queue");

        TextMessage message2 = session.createTextMessage("Hello from topic");

        // Send the message
        // NOTE: JMS Message Priority is not supported by the Solace Message Bus
        System.out.println(messageProducer.getClass().getName().toString());
        messageProducer.send(queue, message, DeliveryMode.PERSISTENT, Message.DEFAULT_PRIORITY,
                Message.DEFAULT_TIME_TO_LIVE);

        System.out.printf("Sending message '%s' to queue '%s'...%n", message.getText(), queue.toString());


        messageProducer2.send(topic, message2, DeliveryMode.NON_PERSISTENT,
                Message.DEFAULT_PRIORITY, Message.DEFAULT_TIME_TO_LIVE);

        System.out.printf("Sending message '%s' to topic '%s'...%n", message2.getText(), topic.toString());


        // From the session, create a consumer for the destination.
        MessageConsumer messageConsumer = session.createConsumer(queue);

        // Use the anonymous inner class for receiving messages asynchronously
        messageConsumer.setMessageListener(new MessageListener() {
            @Override
            public void onMessage(Message message) {
                try {
                    if (message instanceof TextMessage) {
                        System.out.printf("TextMessage received queue: '%s'%n", ((TextMessage) message).getText());
                    } else {
                        System.out.println("Message received.");
                    }
                    System.out.println(messageConsumer.getClass().getName().toString());
                    System.out.printf("Message Content:%n%s%n", SolJmsUtility.dumpMessage(message));

                    // ACK the received message manually because of the set SupportedProperty.SOL_CLIENT_ACKNOWLEDGE above
//                    message.acknowledge();

                    latch.countDown(); // unblock the main thread
                } catch (JMSException ex) {
                    System.out.println("Error processing incoming message queue.");
                    ex.printStackTrace();
                }
            }
        });

        // Start receiving messages
       // connection.start();
        System.out.println("Awaiting message...");
        // the main thread blocks at the next statement until a message received
        latch.await();

        connection.stop();
        // Close everything in the order reversed from the opening order
        // NOTE: as the interfaces below extend AutoCloseable,
        // with them it's possible to use the "try-with-resources" Java statement
        // see details at https://docs.oracle.com/javase/tutorial/essential/exceptions/tryResourceClose.html
        messageConsumer.close();
        messageConsumer2.close();
        session.close();
        connection.close();
    }

    private Properties setupPropertiesForConnection() {
        final Properties properties = new Properties();
        properties.setProperty(SolaceProperties.TransportLayerProperties.HOST, configProperties.getHostUrl());          // host:port
        properties.setProperty(SolaceProperties.ServiceProperties.VPN_NAME, configProperties.getVpnName());     // message-vpn
        properties.setProperty(SolaceProperties.AuthenticationProperties.SCHEME_BASIC_USER_NAME, configProperties.getUserName());      // client-username
        properties.setProperty(SolaceProperties.AuthenticationProperties.SCHEME_BASIC_PASSWORD, configProperties.getPassword());  // client-password
        properties.setProperty(SolaceProperties.TransportLayerProperties.RECONNECTION_ATTEMPTS, configProperties.getReconnectionAttempts());  // recommended settings
        properties.setProperty(SolaceProperties.TransportLayerProperties.CONNECTION_RETRIES_PER_HOST, configProperties.getConnectionRetriesPerHost());
        return properties;
    }

    //This method will be called once just before this bean is removed from the application context
    // and can be used to do housekeeping activities like publisher termination and messagingService disconnection
    @PreDestroy
    public void houseKeepingOnBeanDestroy() {
        log.info("The bean is getting destroyed, doing housekeeping activities");
        publisher.terminate(1000);
        messagingService.disconnect();
    }
}
