package com.demo.orderapi.config;

import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RabbitMQConfig {

    @Value("${rabbitmq.exchange.orders}")
    private String ordersExchange;

    @Value("${rabbitmq.queue.orders}")
    private String ordersQueue;

    @Value("${rabbitmq.routing-key.orders}")
    private String ordersRoutingKey;

    /**
     * EXCHANGE: É o "roteador" de mensagens.
     * O produtor envia mensagens para a Exchange, não diretamente para a fila.
     * A Exchange decide para qual fila encaminhar a mensagem com base na routing key.
     *
     * DirectExchange: roteia mensagens para filas cuja binding key corresponde exatamente à routing key da mensagem.
     */
    @Bean
    public DirectExchange ordersExchange() {
        return new DirectExchange(ordersExchange);
    }

    /**
     * QUEUE: A fila onde os pedidos ficam armazenados aguardando processamento.
     *
     * Argumentos importantes:
     * - x-dead-letter-exchange: quando uma mensagem é rejeitada (NACK) sem requeue,
     *   ela é enviada para essa exchange (que roteia para a DLQ).
     * - x-dead-letter-routing-key: a routing key usada ao enviar para a DLQ.
     * - x-message-ttl: tempo máximo (em ms) que uma mensagem pode ficar na fila.
     *   Após esse tempo, ela também vai para a DLQ.
     */
    @Bean
    public Queue ordersQueue() {
        return QueueBuilder.durable(ordersQueue)
                .withArgument("x-dead-letter-exchange", ordersExchange)
                .withArgument("x-dead-letter-routing-key", "orders.dlq.routing-key")
                .withArgument("x-message-ttl", 300000) // 5 minutos
                .build();
    }

    /**
     * BINDING: Liga a Exchange à Queue usando a Routing Key.
     * Mensagens enviadas para a exchange com a routing key "orders.routing-key"
     * serão entregues na fila "orders.queue".
     */
    @Bean
    public Binding ordersBinding() {
        return BindingBuilder
                .bind(ordersQueue())
                .to(ordersExchange())
                .with(ordersRoutingKey);
    }

    /**
     * Configura o conversor de mensagens para JSON.
     * Sem isso, o Spring AMQP serializa objetos Java em formato binário,
     * o que é difícil de depurar. Com JSON, você consegue ler as mensagens
     * diretamente no painel do RabbitMQ.
     */
    @Bean
    public Jackson2JsonMessageConverter messageConverter() {
        return new Jackson2JsonMessageConverter();
    }

    /**
     * Configura o RabbitTemplate com o conversor JSON.
     * O RabbitTemplate é o componente que o produtor usa para enviar mensagens.
     */
    @Bean
    public RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        template.setMessageConverter(messageConverter());
        return template;
    }
}