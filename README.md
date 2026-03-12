# Guia Completo: Sistema de Filas com RabbitMQ e Java

**Projeto:** E-commerce Order Processing System  
**Objetivo:** Aprender na prática os conceitos de filas de mensagens, incluindo produtores, consumidores, retry e Dead Letter Queue (DLQ), construindo um sistema real e útil do zero.

---

## Visão Geral do Projeto

Você vai construir um sistema de **processamento de pedidos de e-commerce** composto por três serviços Java independentes que se comunicam exclusivamente via filas no RabbitMQ. Quando um cliente faz um pedido, ele não é processado na hora — ele entra em uma fila, e os serviços o processam de forma assíncrona. Isso é exatamente como sistemas reais como Mercado Livre, Amazon e iFood funcionam internamente.

### Por que esse projeto faz sentido usar filas?

Imagine um dia de Black Friday: milhares de pedidos chegando ao mesmo tempo. Sem filas, o sistema travaria ou perderia pedidos. Com filas, cada pedido é enfileirado com segurança e processado na ordem, sem sobrecarregar os serviços de pagamento e estoque. Além disso, se o serviço de pagamento cair por 5 minutos, os pedidos ficam esperando na fila e são processados quando ele voltar — nenhum pedido é perdido.

### Arquitetura do Sistema

```
┌─────────────────────────────────────────────────────────────────────┐
│                         SISTEMA DE PEDIDOS                          │
│                                                                     │
│  ┌──────────────┐     ┌─────────────────────────────────────────┐  │
│  │   Cliente    │     │              RabbitMQ                   │  │
│  │  (curl/HTTP) │     │                                         │  │
│  └──────┬───────┘     │  ┌──────────────────────────────────┐  │  │
│         │             │  │   Exchange: orders.exchange       │  │  │
│         │ POST /orders│  │   (Direct Exchange)               │  │  │
│         ▼             │  └──────────────┬───────────────────┘  │  │
│  ┌──────────────┐     │                 │                        │  │
│  │  Serviço 1   │     │    routing      │  routing               │  │
│  │  order-api   │────▶│    key:         │  key:                  │  │
│  │  (Produtor)  │     │    "orders"     │  "orders.dlq"          │  │
│  └──────────────┘     │                 │                        │  │
│                        │  ┌──────────────▼──┐  ┌──────────────┐ │  │
│                        │  │  orders.queue   │  │  orders.dlq  │ │  │
│                        │  │  (Fila Principal│  │  (Dead Letter│ │  │
│                        │  │   com retry)    │  │   Queue)     │ │  │
│                        │  └──────────────┬──┘  └──────┬───────┘ │  │
│                        └─────────────────│─────────────│─────────┘  │
│                                          │             │             │
│                          ┌───────────────▼──┐  ┌───────▼──────────┐ │
│                          │   Serviço 2      │  │   Serviço 3      │ │
│                          │ order-processor  │  │  dlq-analyzer    │ │
│                          │  (Consumidor     │  │  (Consumidor     │ │
│                          │   Principal)     │  │   da DLQ)        │ │
│                          └──────────────────┘  └──────────────────┘ │
└─────────────────────────────────────────────────────────────────────┘
```

### Os Três Serviços

| Serviço | Papel | Responsabilidade |
|---|---|---|
| `order-api` | **Produtor** | Recebe pedidos via HTTP e os publica na fila |
| `order-processor` | **Consumidor Principal** | Consome pedidos, processa pagamento e estoque |
| `dlq-analyzer` | **Consumidor da DLQ** | Consome mensagens que falharam e registra para análise |

### Conceitos que você vai aprender

| Conceito | Onde aparece no projeto |
|---|---|
| **Exchange** | `orders.exchange` roteia mensagens para as filas corretas |
| **Queue (Fila)** | `orders.queue` armazena pedidos aguardando processamento |
| **Producer (Produtor)** | `order-api` publica mensagens na exchange |
| **Consumer (Consumidor)** | `order-processor` consome e processa as mensagens |
| **Routing Key** | Define para qual fila a mensagem vai dentro da exchange |
| **Acknowledgement (ACK/NACK)** | Confirma ou rejeita o processamento de uma mensagem |
| **Retry (Reprocessamento)** | Tenta processar a mensagem novamente após falha |
| **Dead Letter Queue (DLQ)** | Recebe mensagens que falharam após todas as tentativas |
| **TTL (Time To Live)** | Tempo máximo que uma mensagem pode ficar na fila |

---

## Pré-requisitos: O que você precisa instalar

Antes de começar a codificar, você precisa de quatro ferramentas instaladas na sua máquina. A seguir, as instruções para cada sistema operacional.

### 1. Java Development Kit (JDK) 17 ou superior

O JDK é o ambiente de execução e compilação do Java. Recomendamos o JDK 21 (LTS).

**Windows:**
Acesse [https://adoptium.net](https://adoptium.net), baixe o instalador do **Temurin JDK 21** para Windows (`.msi`) e execute-o. Marque a opção de adicionar ao PATH durante a instalação.

**macOS:**
```bash
# Instale o Homebrew primeiro se não tiver: https://brew.sh
brew install --cask temurin@21
```

**Linux (Ubuntu/Debian):**
```bash
sudo apt update
sudo apt install -y openjdk-21-jdk
```

**Verificação (todos os sistemas):**
```bash
java -version
# Deve exibir: openjdk version "21.x.x" ...
```

---

### 2. Apache Maven 3.9+

O Maven é a ferramenta de build e gerenciamento de dependências do projeto Java.

**Windows:**
Acesse [https://maven.apache.org/download.cgi](https://maven.apache.org/download.cgi), baixe o arquivo `apache-maven-3.9.x-bin.zip`, extraia em `C:\Program Files\Maven` e adicione `C:\Program Files\Maven\bin` à variável de ambiente `PATH`.

**macOS:**
```bash
brew install maven
```

**Linux (Ubuntu/Debian):**
```bash
sudo apt install -y maven
```

**Verificação:**
```bash
mvn -version
# Deve exibir: Apache Maven 3.9.x ...
```

---

### 3. Docker Desktop

O Docker será usado para rodar o RabbitMQ localmente sem precisar instalá-lo diretamente no sistema operacional. É a forma mais prática e limpa de fazer isso.

**Windows e macOS:**
Acesse [https://www.docker.com/products/docker-desktop](https://www.docker.com/products/docker-desktop) e baixe o instalador para o seu sistema. Após instalar, abra o Docker Desktop e aguarde ele iniciar completamente (ícone da baleia na barra de tarefas fica estável).

**Linux (Ubuntu):**
```bash
# Instala o Docker Engine
curl -fsSL https://get.docker.com | sudo sh

# Adiciona seu usuário ao grupo docker (para não precisar de sudo)
sudo usermod -aG docker $USER

# Reinicie o terminal ou execute:
newgrp docker

# Instala o Docker Compose
sudo apt install -y docker-compose-plugin
```

**Verificação:**
```bash
docker --version
# Deve exibir: Docker version 24.x.x ...

docker compose version
# Deve exibir: Docker Compose version v2.x.x ...
```

---

### 4. IDE: IntelliJ IDEA (recomendado)

Uma boa IDE vai acelerar muito o desenvolvimento. O IntelliJ IDEA Community Edition é gratuito e excelente para Java com Spring Boot.

Acesse [https://www.jetbrains.com/idea/download](https://www.jetbrains.com/idea/download), baixe a versão **Community** (gratuita) para o seu sistema e instale normalmente.

> **Alternativa:** Se preferir, pode usar o VS Code com a extensão **Extension Pack for Java** da Microsoft. Acesse [https://code.visualstudio.com](https://code.visualstudio.com).

---

## Estrutura de Pastas do Projeto

Após instalar tudo, crie a seguinte estrutura de pastas no seu computador. Você pode criar manualmente ou via terminal:

```bash
mkdir -p ecommerce-queue-demo
cd ecommerce-queue-demo
mkdir -p order-api/src/main/java/com/demo/orderapi/{config,controller,dto,publisher}
mkdir -p order-api/src/main/resources
mkdir -p order-processor/src/main/java/com/demo/orderprocessor/{config,consumer,service}
mkdir -p order-processor/src/main/resources
mkdir -p dlq-analyzer/src/main/java/com/demo/dlqanalyzer/{config,consumer}
mkdir -p dlq-analyzer/src/main/resources
```

A estrutura final deve ser assim:

```
ecommerce-queue-demo/
│
├── docker-compose.yml              ← Sobe o RabbitMQ com Docker
│
├── order-api/                      ← Serviço 1: Produtor (API REST)
│   ├── pom.xml
│   └── src/main/
│       ├── java/com/demo/orderapi/
│       │   ├── config/
│       │   │   └── RabbitMQConfig.java
│       │   ├── controller/
│       │   │   └── OrderController.java
│       │   ├── dto/
│       │   │   └── OrderRequest.java
│       │   ├── publisher/
│       │   │   └── OrderPublisher.java
│       │   └── OrderApiApplication.java
│       └── resources/
│           └── application.yml
│
├── order-processor/                ← Serviço 2: Consumidor Principal
│   ├── pom.xml
│   └── src/main/
│       ├── java/com/demo/orderprocessor/
│       │   ├── config/
│       │   │   └── RabbitMQConfig.java
│       │   ├── consumer/
│       │   │   └── OrderConsumer.java
│       │   ├── service/
│       │   │   └── OrderProcessingService.java
│       │   └── OrderProcessorApplication.java
│       └── resources/
│           └── application.yml
│
└── dlq-analyzer/                   ← Serviço 3: Consumidor da DLQ
    ├── pom.xml
    └── src/main/
        ├── java/com/demo/dlqanalyzer/
        │   ├── config/
        │   │   └── RabbitMQConfig.java
        │   ├── consumer/
        │   │   └── DlqConsumer.java
        │   └── DlqAnalyzerApplication.java
        └── resources/
            └── application.yml
```

---

## Passo 1: Subir o RabbitMQ com Docker

O primeiro passo é ter o RabbitMQ rodando localmente. Vamos usar o Docker para isso, o que é muito mais simples do que instalar o RabbitMQ diretamente.

### 1.1 — Criar o arquivo `docker-compose.yml`

Na raiz da pasta `ecommerce-queue-demo/`, crie o arquivo `docker-compose.yml` com o seguinte conteúdo:

```yaml
version: '3.8'

services:
  rabbitmq:
    image: rabbitmq:3.13-management
    container_name: rabbitmq-demo
    ports:
      - "5672:5672"    # Porta de conexão AMQP (usada pela aplicação Java)
      - "15672:15672"  # Porta do painel de administração web
    environment:
      RABBITMQ_DEFAULT_USER: admin
      RABBITMQ_DEFAULT_PASS: admin123
    volumes:
      - rabbitmq_data:/var/lib/rabbitmq
    healthcheck:
      test: ["CMD", "rabbitmq-diagnostics", "ping"]
      interval: 10s
      timeout: 5s
      retries: 5

volumes:
  rabbitmq_data:
```

> **O que está acontecendo aqui?** Estamos usando a imagem oficial do RabbitMQ com o plugin de gerenciamento (`management`) já habilitado. Isso nos dá acesso a um painel web visual para monitorar as filas em tempo real. A porta `5672` é onde a aplicação Java vai se conectar, e a `15672` é onde fica o painel web.

### 1.2 — Subir o container

No terminal, dentro da pasta `ecommerce-queue-demo/`, execute:

```bash
docker compose up -d
```

A flag `-d` faz o container rodar em segundo plano (detached mode).

### 1.3 — Verificar se está funcionando

```bash
docker compose ps
# Deve mostrar o container "rabbitmq-demo" com status "healthy"
```

Agora acesse o painel de administração no navegador:

**URL:** [http://localhost:15672](http://localhost:15672)  
**Usuário:** `admin`  
**Senha:** `admin123`

Você verá o dashboard do RabbitMQ. Por enquanto, as filas ainda não existem — elas serão criadas automaticamente quando os serviços Java iniciarem. Deixe essa aba aberta, pois você vai usá-la bastante para monitorar as mensagens.

---

## Passo 2: Criar o Serviço 1 — `order-api` (Produtor)

Este serviço é uma API REST simples. Ele recebe um pedido via HTTP POST e o publica na fila do RabbitMQ. Ele **não processa** o pedido — apenas o enfileira.

### 2.1 — Criar o `pom.xml` do `order-api`

Dentro de `order-api/`, crie o arquivo `pom.xml`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0
         https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.2.3</version>
        <relativePath/>
    </parent>

    <groupId>com.demo</groupId>
    <artifactId>order-api</artifactId>
    <version>1.0.0</version>
    <name>order-api</name>
    <description>Serviço Produtor - Recebe pedidos e publica na fila</description>

    <properties>
        <java.version>21</java.version>
    </properties>

    <dependencies>
        <!-- Spring Web: para criar a API REST -->
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-web</artifactId>
        </dependency>

        <!-- Spring AMQP: para se comunicar com o RabbitMQ -->
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-amqp</artifactId>
        </dependency>

        <!-- Jackson: para serializar/deserializar objetos Java em JSON -->
        <dependency>
            <groupId>com.fasterxml.jackson.core</groupId>
            <artifactId>jackson-databind</artifactId>
        </dependency>

        <!-- Lombok: para reduzir código boilerplate (getters, setters, etc.) -->
        <dependency>
            <groupId>org.projectlombok</groupId>
            <artifactId>lombok</artifactId>
            <optional>true</optional>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
            </plugin>
        </plugins>
    </build>
</project>
```

### 2.2 — Criar o `application.yml` do `order-api`

Em `order-api/src/main/resources/application.yml`:

```yaml
server:
  port: 8080

spring:
  application:
    name: order-api

  rabbitmq:
    host: localhost
    port: 5672
    username: admin
    password: admin123
    virtual-host: /

# Configurações customizadas das filas (você vai referenciar essas chaves no código)
rabbitmq:
  exchange:
    orders: orders.exchange
  queue:
    orders: orders.queue
  routing-key:
    orders: orders.routing-key
```

> **Dica:** Usar um arquivo `application.yml` para centralizar as configurações é uma boa prática. Assim, se você mudar o nome de uma fila, muda em um só lugar.

### 2.3 — Criar a classe de configuração `RabbitMQConfig.java`

Em `order-api/src/main/java/com/demo/orderapi/config/RabbitMQConfig.java`:

```java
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
     * DirectExchange: roteia mensagens para filas cuja binding key
     * corresponde exatamente à routing key da mensagem.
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
```

### 2.4 — Criar o DTO `OrderRequest.java`

Em `order-api/src/main/java/com/demo/orderapi/dto/OrderRequest.java`:

```java
package com.demo.orderapi.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

/**
 * DTO (Data Transfer Object) que representa um pedido.
 * Este objeto será serializado em JSON e enviado como mensagem para a fila.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderRequest {

    // ID único do pedido, gerado automaticamente
    @Builder.Default
    private String orderId = UUID.randomUUID().toString();

    // ID do cliente que fez o pedido
    private String customerId;

    // Lista de produtos no pedido
    private List<OrderItem> items;

    // Valor total do pedido
    private BigDecimal totalAmount;

    // Endereço de entrega
    private String deliveryAddress;

    // Timestamp de criação do pedido
    @Builder.Default
    private LocalDateTime createdAt = LocalDateTime.now();

    // Flag para simular falha no processamento (útil para testar a DLQ!)
    @Builder.Default
    private boolean simulateFailure = false;

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class OrderItem {
        private String productId;
        private String productName;
        private Integer quantity;
        private BigDecimal unitPrice;
    }
}
```

### 2.5 — Criar o `OrderPublisher.java`

Em `order-api/src/main/java/com/demo/orderapi/publisher/OrderPublisher.java`:

```java
package com.demo.orderapi.publisher;

import com.demo.orderapi.dto.OrderRequest;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderPublisher {

    private final RabbitTemplate rabbitTemplate;

    @Value("${rabbitmq.exchange.orders}")
    private String ordersExchange;

    @Value("${rabbitmq.routing-key.orders}")
    private String ordersRoutingKey;

    /**
     * Publica um pedido na fila do RabbitMQ.
     *
     * O RabbitTemplate serializa o objeto OrderRequest para JSON
     * e o envia para a exchange especificada com a routing key definida.
     * A exchange então roteia a mensagem para a fila correta.
     */
    public void publishOrder(OrderRequest order) {
        log.info("Publicando pedido na fila | orderId={} | customerId={}",
                order.getOrderId(), order.getCustomerId());

        rabbitTemplate.convertAndSend(ordersExchange, ordersRoutingKey, order);

        log.info("Pedido publicado com sucesso | orderId={}", order.getOrderId());
    }
}
```

### 2.6 — Criar o `OrderController.java`

Em `order-api/src/main/java/com/demo/orderapi/controller/OrderController.java`:

```java
package com.demo.orderapi.controller;

import com.demo.orderapi.dto.OrderRequest;
import com.demo.orderapi.publisher.OrderPublisher;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@Slf4j
@RestController
@RequestMapping("/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderPublisher orderPublisher;

    /**
     * Endpoint para criar um novo pedido.
     *
     * Fluxo:
     * 1. Recebe o pedido via HTTP POST
     * 2. Publica na fila (não processa!)
     * 3. Retorna 202 ACCEPTED imediatamente
     *
     * O status 202 (Accepted) é semanticamente correto aqui:
     * significa "recebi seu pedido, mas ainda não processei".
     * Diferente do 200 (OK) que indicaria processamento completo.
     */
    @PostMapping
    public ResponseEntity<Map<String, String>> createOrder(@RequestBody OrderRequest order) {
        log.info("Recebendo requisição de novo pedido | customerId={}", order.getCustomerId());

        orderPublisher.publishOrder(order);

        return ResponseEntity
                .status(HttpStatus.ACCEPTED)
                .body(Map.of(
                        "status", "QUEUED",
                        "orderId", order.getOrderId(),
                        "message", "Pedido recebido e enfileirado para processamento"
                ));
    }

    /**
     * Endpoint de health check — útil para verificar se o serviço está no ar.
     */
    @GetMapping("/health")
    public ResponseEntity<Map<String, String>> health() {
        return ResponseEntity.ok(Map.of("status", "UP", "service", "order-api"));
    }
}
```

### 2.7 — Criar a classe principal `OrderApiApplication.java`

Em `order-api/src/main/java/com/demo/orderapi/OrderApiApplication.java`:

```java
package com.demo.orderapi;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class OrderApiApplication {
    public static void main(String[] args) {
        SpringApplication.run(OrderApiApplication.class, args);
    }
}
```

---

## Passo 3: Criar o Serviço 2 — `order-processor` (Consumidor Principal)

Este é o coração do sistema. Ele fica "ouvindo" a fila de pedidos e processa cada um. Aqui você vai ver na prática como funciona o **ACK/NACK**, o **retry** e o envio para a **DLQ**.

### 3.1 — Criar o `pom.xml` do `order-processor`

Em `order-processor/pom.xml`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0
         https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.2.3</version>
        <relativePath/>
    </parent>

    <groupId>com.demo</groupId>
    <artifactId>order-processor</artifactId>
    <version>1.0.0</version>
    <name>order-processor</name>
    <description>Serviço Consumidor - Processa pedidos da fila</description>

    <properties>
        <java.version>21</java.version>
    </properties>

    <dependencies>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-amqp</artifactId>
        </dependency>
        <dependency>
            <groupId>com.fasterxml.jackson.core</groupId>
            <artifactId>jackson-databind</artifactId>
        </dependency>
        <dependency>
            <groupId>com.fasterxml.jackson.datatype</groupId>
            <artifactId>jackson-datatype-jsr310</artifactId>
        </dependency>
        <dependency>
            <groupId>org.projectlombok</groupId>
            <artifactId>lombok</artifactId>
            <optional>true</optional>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
            </plugin>
        </plugins>
    </build>
</project>
```

### 3.2 — Criar o `application.yml` do `order-processor`

Em `order-processor/src/main/resources/application.yml`:

```yaml
spring:
  application:
    name: order-processor

  rabbitmq:
    host: localhost
    port: 5672
    username: admin
    password: admin123
    virtual-host: /
    listener:
      simple:
        # Modo de acknowledge manual: o consumidor decide quando confirmar
        # ou rejeitar a mensagem. Isso é fundamental para garantir que
        # mensagens não sejam perdidas em caso de falha.
        acknowledge-mode: manual

        # Configuração de retry: quantas vezes tentar reprocessar antes de
        # enviar para a DLQ.
        retry:
          enabled: true
          initial-interval: 2000   # Espera 2 segundos antes da 1ª tentativa
          max-attempts: 3          # Tenta no máximo 3 vezes
          multiplier: 2.0          # Dobra o intervalo a cada tentativa (backoff exponencial)
          max-interval: 10000      # Intervalo máximo de 10 segundos entre tentativas

        # Quantas mensagens o consumidor pode pegar de uma vez antes de confirmar
        prefetch: 1

rabbitmq:
  exchange:
    orders: orders.exchange
  queue:
    orders: orders.queue
    dlq: orders.dlq
  routing-key:
    orders: orders.routing-key
    dlq: orders.dlq.routing-key
```

### 3.3 — Criar o `RabbitMQConfig.java` do `order-processor`

Em `order-processor/src/main/java/com/demo/orderprocessor/config/RabbitMQConfig.java`:

```java
package com.demo.orderprocessor.config;

import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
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

    @Value("${rabbitmq.queue.dlq}")
    private String dlqQueue;

    @Value("${rabbitmq.routing-key.orders}")
    private String ordersRoutingKey;

    @Value("${rabbitmq.routing-key.dlq}")
    private String dlqRoutingKey;

    @Bean
    public DirectExchange ordersExchange() {
        return new DirectExchange(ordersExchange);
    }

    /**
     * Fila principal com configuração de Dead Letter.
     *
     * Quando uma mensagem é rejeitada (basicNack com requeue=false),
     * o RabbitMQ automaticamente a encaminha para a exchange definida
     * em "x-dead-letter-exchange" com a routing key "x-dead-letter-routing-key".
     */
    @Bean
    public Queue ordersQueue() {
        return QueueBuilder.durable(ordersQueue)
                .withArgument("x-dead-letter-exchange", ordersExchange)
                .withArgument("x-dead-letter-routing-key", dlqRoutingKey)
                .withArgument("x-message-ttl", 300000)
                .build();
    }

    /**
     * Dead Letter Queue (DLQ): fila que recebe mensagens que falharam.
     *
     * É uma fila comum — o que a torna uma "DLQ" é o fato de ser
     * referenciada como destino de falhas de outra fila.
     * Ela é durável (durable) para sobreviver a reinicializações do broker.
     */
    @Bean
    public Queue deadLetterQueue() {
        return QueueBuilder.durable(dlqQueue).build();
    }

    @Bean
    public Binding ordersBinding() {
        return BindingBuilder.bind(ordersQueue()).to(ordersExchange()).with(ordersRoutingKey);
    }

    /**
     * Binding da DLQ: liga a exchange à fila DLQ usando a routing key de DLQ.
     * Quando uma mensagem vai para a DLQ, ela usa essa routing key.
     */
    @Bean
    public Binding dlqBinding() {
        return BindingBuilder.bind(deadLetterQueue()).to(ordersExchange()).with(dlqRoutingKey);
    }

    @Bean
    public Jackson2JsonMessageConverter messageConverter() {
        return new Jackson2JsonMessageConverter();
    }
}
```

### 3.4 — Criar o `OrderProcessingService.java`

Em `order-processor/src/main/java/com/demo/orderprocessor/service/OrderProcessingService.java`:

```java
package com.demo.orderprocessor.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.Map;

/**
 * Serviço que simula o processamento de um pedido.
 * Em um sistema real, aqui você chamaria APIs de pagamento,
 * verificaria estoque em um banco de dados, etc.
 */
@Slf4j
@Service
public class OrderProcessingService {

    public void validateStock(String orderId, Map<String, Integer> items) {
        log.info("[ESTOQUE] Verificando disponibilidade | orderId={}", orderId);
        // Simulação: em um sistema real, consultaria o banco de dados de estoque
        simulateProcessingDelay(500);
        log.info("[ESTOQUE] Estoque confirmado | orderId={}", orderId);
    }

    public void processPayment(String orderId, String customerId, Object amount) {
        log.info("[PAGAMENTO] Processando pagamento | orderId={} | customerId={}", orderId, customerId);
        // Simulação: em um sistema real, chamaria uma API de gateway de pagamento
        simulateProcessingDelay(800);
        log.info("[PAGAMENTO] Pagamento aprovado | orderId={}", orderId);
    }

    public void sendConfirmationNotification(String orderId, String customerId) {
        log.info("[NOTIFICAÇÃO] Enviando confirmação | orderId={} | customerId={}", orderId, customerId);
        // Simulação: em um sistema real, enviaria um e-mail ou push notification
        simulateProcessingDelay(200);
        log.info("[NOTIFICAÇÃO] Confirmação enviada | orderId={}", orderId);
    }

    private void simulateProcessingDelay(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
```

### 3.5 — Criar o `OrderConsumer.java`

Em `order-processor/src/main/java/com/demo/orderprocessor/consumer/OrderConsumer.java`:

```java
package com.demo.orderprocessor.consumer;

import com.demo.orderprocessor.service.OrderProcessingService;
import com.rabbitmq.client.Channel;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.Map;

@Slf4j
@Component
@RequiredArgsConstructor
public class OrderConsumer {

    private final OrderProcessingService processingService;
    private final Jackson2JsonMessageConverter messageConverter;

    /**
     * Método que consome mensagens da fila de pedidos.
     *
     * @RabbitListener: marca este método como consumidor da fila especificada.
     * O Spring AMQP fica "ouvindo" a fila e chama este método automaticamente
     * quando uma nova mensagem chega.
     *
     * O parâmetro Channel é necessário para o acknowledge manual:
     * - channel.basicAck(): confirma que a mensagem foi processada com sucesso.
     *   O RabbitMQ a remove da fila.
     * - channel.basicNack(tag, multiple, requeue=false): rejeita a mensagem.
     *   Com requeue=false, ela vai para a DLQ em vez de voltar para a fila.
     */
    @RabbitListener(queues = "${rabbitmq.queue.orders}", ackMode = "MANUAL")
    public void consumeOrder(Message message, Channel channel) throws IOException {
        long deliveryTag = message.getMessageProperties().getDeliveryTag();

        try {
            // Deserializa a mensagem JSON para um Map
            @SuppressWarnings("unchecked")
            Map<String, Object> order = (Map<String, Object>) messageConverter
                    .fromMessage(message);

            String orderId = (String) order.get("orderId");
            String customerId = (String) order.get("customerId");
            boolean simulateFailure = Boolean.TRUE.equals(order.get("simulateFailure"));

            log.info("=== PROCESSANDO PEDIDO | orderId={} ===", orderId);

            // Simula uma falha proposital para testar a DLQ
            if (simulateFailure) {
                throw new RuntimeException(
                    "Falha simulada para teste da DLQ | orderId=" + orderId
                );
            }

            // Etapa 1: Validar estoque
            processingService.validateStock(orderId, Map.of());

            // Etapa 2: Processar pagamento
            processingService.processPayment(orderId, customerId,
                    order.get("totalAmount"));

            // Etapa 3: Enviar notificação de confirmação
            processingService.sendConfirmationNotification(orderId, customerId);

            log.info("=== PEDIDO PROCESSADO COM SUCESSO | orderId={} ===", orderId);

            // ACK: confirma que a mensagem foi processada. O RabbitMQ a remove da fila.
            channel.basicAck(deliveryTag, false);

        } catch (Exception e) {
            log.error("ERRO ao processar pedido | erro={}", e.getMessage());

            // NACK com requeue=false: rejeita a mensagem e NÃO a devolve para a fila.
            // O RabbitMQ vai encaminhá-la para a Dead Letter Queue (DLQ).
            channel.basicNack(deliveryTag, false, false);

            log.warn("Mensagem enviada para a DLQ após falha no processamento.");
        }
    }
}
```

### 3.6 — Criar a classe principal `OrderProcessorApplication.java`

Em `order-processor/src/main/java/com/demo/orderprocessor/OrderProcessorApplication.java`:

```java
package com.demo.orderprocessor;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class OrderProcessorApplication {
    public static void main(String[] args) {
        SpringApplication.run(OrderProcessorApplication.class, args);
    }
}
```

---

## Passo 4: Criar o Serviço 3 — `dlq-analyzer` (Consumidor da DLQ)

Este serviço monitora a Dead Letter Queue. Quando um pedido falha repetidamente e vai para a DLQ, este serviço o consome, registra um log detalhado com as informações do erro e simula o envio de um alerta para a equipe de suporte.

### 4.1 — Criar o `pom.xml` do `dlq-analyzer`

Em `dlq-analyzer/pom.xml`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0
         https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.2.3</version>
        <relativePath/>
    </parent>

    <groupId>com.demo</groupId>
    <artifactId>dlq-analyzer</artifactId>
    <version>1.0.0</version>
    <name>dlq-analyzer</name>
    <description>Consumidor da Dead Letter Queue - Analisa pedidos com falha</description>

    <properties>
        <java.version>21</java.version>
    </properties>

    <dependencies>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-amqp</artifactId>
        </dependency>
        <dependency>
            <groupId>com.fasterxml.jackson.core</groupId>
            <artifactId>jackson-databind</artifactId>
        </dependency>
        <dependency>
            <groupId>com.fasterxml.jackson.datatype</groupId>
            <artifactId>jackson-datatype-jsr310</artifactId>
        </dependency>
        <dependency>
            <groupId>org.projectlombok</groupId>
            <artifactId>lombok</artifactId>
            <optional>true</optional>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
            </plugin>
        </plugins>
    </build>
</project>
```

### 4.2 — Criar o `application.yml` do `dlq-analyzer`

Em `dlq-analyzer/src/main/resources/application.yml`:

```yaml
spring:
  application:
    name: dlq-analyzer

  rabbitmq:
    host: localhost
    port: 5672
    username: admin
    password: admin123
    virtual-host: /
    listener:
      simple:
        acknowledge-mode: manual
        prefetch: 1

rabbitmq:
  exchange:
    orders: orders.exchange
  queue:
    dlq: orders.dlq
  routing-key:
    dlq: orders.dlq.routing-key
```

### 4.3 — Criar o `RabbitMQConfig.java` do `dlq-analyzer`

Em `dlq-analyzer/src/main/java/com/demo/dlqanalyzer/config/RabbitMQConfig.java`:

```java
package com.demo.dlqanalyzer.config;

import org.springframework.amqp.core.*;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RabbitMQConfig {

    @Value("${rabbitmq.exchange.orders}")
    private String ordersExchange;

    @Value("${rabbitmq.queue.dlq}")
    private String dlqQueue;

    @Value("${rabbitmq.routing-key.dlq}")
    private String dlqRoutingKey;

    @Bean
    public DirectExchange ordersExchange() {
        return new DirectExchange(ordersExchange);
    }

    @Bean
    public Queue deadLetterQueue() {
        return QueueBuilder.durable(dlqQueue).build();
    }

    @Bean
    public Binding dlqBinding() {
        return BindingBuilder.bind(deadLetterQueue()).to(ordersExchange()).with(dlqRoutingKey);
    }

    @Bean
    public Jackson2JsonMessageConverter messageConverter() {
        return new Jackson2JsonMessageConverter();
    }
}
```

### 4.4 — Criar o `DlqConsumer.java`

Em `dlq-analyzer/src/main/java/com/demo/dlqanalyzer/consumer/DlqConsumer.java`:

```java
package com.demo.dlqanalyzer.consumer;

import com.rabbitmq.client.Channel;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.Map;

@Slf4j
@Component
@RequiredArgsConstructor
public class DlqConsumer {

    private final Jackson2JsonMessageConverter messageConverter;

    /**
     * Consome mensagens da Dead Letter Queue.
     *
     * Aqui você pode implementar diversas estratégias:
     * 1. Registrar o erro em um banco de dados para auditoria
     * 2. Enviar um alerta para o time de operações (Slack, PagerDuty, etc.)
     * 3. Tentar corrigir automaticamente o problema e reprocessar
     * 4. Notificar o cliente que houve um problema com o pedido
     */
    @RabbitListener(queues = "${rabbitmq.queue.dlq}", ackMode = "MANUAL")
    public void analyzeDlqMessage(Message message, Channel channel) throws IOException {
        long deliveryTag = message.getMessageProperties().getDeliveryTag();

        try {
            @SuppressWarnings("unchecked")
            Map<String, Object> failedOrder = (Map<String, Object>) messageConverter
                    .fromMessage(message);

            String orderId = (String) failedOrder.get("orderId");
            String customerId = (String) failedOrder.get("customerId");

            // Extrai informações de morte da mensagem (quantas vezes falhou, etc.)
            Map<String, Object> headers = message.getMessageProperties().getHeaders();

            log.error("╔══════════════════════════════════════════════════════════╗");
            log.error("║           MENSAGEM NA DEAD LETTER QUEUE (DLQ)           ║");
            log.error("╠══════════════════════════════════════════════════════════╣");
            log.error("║ orderId    : {}", orderId);
            log.error("║ customerId : {}", customerId);
            log.error("║ totalAmount: {}", failedOrder.get("totalAmount"));
            log.error("║ createdAt  : {}", failedOrder.get("createdAt"));
            log.error("╠══════════════════════════════════════════════════════════╣");
            log.error("║ Headers de morte da mensagem:");
            if (headers.containsKey("x-death")) {
                log.error("║ {}", headers.get("x-death"));
            }
            log.error("╚══════════════════════════════════════════════════════════╝");

            // Simula o envio de alerta para a equipe de suporte
            sendAlertToSupportTeam(orderId, customerId);

            // ACK: confirma o recebimento da mensagem da DLQ
            channel.basicAck(deliveryTag, false);

        } catch (Exception e) {
            log.error("Erro ao analisar mensagem da DLQ: {}", e.getMessage());
            // Rejeita sem requeue para não criar um loop infinito na DLQ
            channel.basicNack(deliveryTag, false, false);
        }
    }

    private void sendAlertToSupportTeam(String orderId, String customerId) {
        // Em um sistema real: Slack API, PagerDuty, e-mail, etc.
        log.warn("[ALERTA SUPORTE] Pedido {} do cliente {} falhou e precisa de atenção manual!",
                orderId, customerId);
    }
}
```

### 4.5 — Criar a classe principal `DlqAnalyzerApplication.java`

Em `dlq-analyzer/src/main/java/com/demo/dlqanalyzer/DlqAnalyzerApplication.java`:

```java
package com.demo.dlqanalyzer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class DlqAnalyzerApplication {
    public static void main(String[] args) {
        SpringApplication.run(DlqAnalyzerApplication.class, args);
    }
}
```

---

## Passo 5: Compilar e Executar o Sistema

Agora que todos os arquivos estão criados, é hora de compilar e rodar tudo.

### 5.1 — Garantir que o RabbitMQ está rodando

```bash
cd ecommerce-queue-demo
docker compose up -d
docker compose ps
# Aguarde o status ficar "healthy"
```

### 5.2 — Compilar os três serviços

Abra **três terminais separados** (ou três abas do terminal). Em cada um, navegue até a pasta do respectivo serviço e execute o build:

**Terminal 1 — order-api:**
```bash
cd ecommerce-queue-demo/order-api
mvn clean package -DskipTests
```

**Terminal 2 — order-processor:**
```bash
cd ecommerce-queue-demo/order-processor
mvn clean package -DskipTests
```

**Terminal 3 — dlq-analyzer:**
```bash
cd ecommerce-queue-demo/dlq-analyzer
mvn clean package -DskipTests
```

> A primeira execução do Maven pode demorar alguns minutos, pois ele vai baixar todas as dependências do Spring Boot. As próximas serão muito mais rápidas.

### 5.3 — Iniciar os serviços

Após o build, inicie cada serviço no seu respectivo terminal:

**Terminal 1:**
```bash
java -jar target/order-api-1.0.0.jar
```

**Terminal 2:**
```bash
java -jar target/order-processor-1.0.0.jar
```

**Terminal 3:**
```bash
java -jar target/dlq-analyzer-1.0.0.jar
```

---

## Passo 6: Testar o Sistema

Com tudo rodando, é hora de testar! Abra um **quarto terminal** para enviar as requisições.

### Teste 1: Pedido com sucesso

```bash
curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "cliente-001",
    "deliveryAddress": "Rua das Flores, 123 - São Paulo/SP",
    "totalAmount": 299.90,
    "simulateFailure": false,
    "items": [
      {
        "productId": "prod-001",
        "productName": "Tênis Nike Air Max",
        "quantity": 1,
        "unitPrice": 299.90
      }
    ]
  }'
```

**O que observar:**
- No terminal do `order-api`: log de publicação na fila.
- No terminal do `order-processor`: logs de validação de estoque, pagamento e notificação.
- No painel do RabbitMQ ([http://localhost:15672](http://localhost:15672)): a mensagem passou pela fila e foi consumida.

### Teste 2: Pedido que vai para a DLQ

```bash
curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "cliente-002",
    "deliveryAddress": "Av. Paulista, 1000 - São Paulo/SP",
    "totalAmount": 150.00,
    "simulateFailure": true,
    "items": [
      {
        "productId": "prod-002",
        "productName": "Camiseta Polo",
        "quantity": 2,
        "unitPrice": 75.00
      }
    ]
  }'
```

**O que observar:**
- No terminal do `order-processor`: log de erro e mensagem sendo enviada para a DLQ.
- No terminal do `dlq-analyzer`: log detalhado com as informações do pedido que falhou e o alerta para o suporte.
- No painel do RabbitMQ: a mensagem aparece brevemente na `orders.queue` e depois move para `orders.dlq`.

### Teste 3: Carga de pedidos (stress test)

```bash
# Envia 10 pedidos de sucesso em sequência
for i in $(seq 1 10); do
  curl -s -X POST http://localhost:8080/orders \
    -H "Content-Type: application/json" \
    -d "{
      \"customerId\": \"cliente-$i\",
      \"deliveryAddress\": \"Rua Teste, $i\",
      \"totalAmount\": $((i * 50)).00,
      \"simulateFailure\": false,
      \"items\": [{
        \"productId\": \"prod-$i\",
        \"productName\": \"Produto $i\",
        \"quantity\": 1,
        \"unitPrice\": $((i * 50)).00
      }]
    }" &
done
wait
echo "Todos os pedidos enviados!"
```

**O que observar:** No painel do RabbitMQ, você verá a fila `orders.queue` acumular mensagens e o `order-processor` processando uma a uma (por causa do `prefetch: 1`). Isso demonstra visualmente o comportamento de uma fila sob carga.

---

## Conceitos Aprofundados: O que está acontecendo por baixo dos panos

### ACK, NACK e a garantia de entrega

Quando o `order-processor` consome uma mensagem, o RabbitMQ não a remove imediatamente da fila. Ela fica em estado "Unacknowledged" (não confirmada). Só é removida quando o consumidor envia um **ACK** (`channel.basicAck()`). Se o serviço cair antes de enviar o ACK, o RabbitMQ recoloca a mensagem na fila para ser processada por outro consumidor. Isso garante que **nenhuma mensagem seja perdida**.

O **NACK** (`channel.basicNack()`) é o oposto: o consumidor diz ao broker que não conseguiu processar a mensagem. Com `requeue=false`, a mensagem vai para a DLQ em vez de voltar para a fila principal, evitando um loop infinito de reprocessamento.

### Backoff Exponencial no Retry

Configuramos `multiplier: 2.0` no retry. Isso significa que o intervalo entre tentativas dobra a cada falha:

| Tentativa | Intervalo de espera |
|---|---|
| 1ª tentativa | 2 segundos |
| 2ª tentativa | 4 segundos |
| 3ª tentativa | 8 segundos (máximo: 10s) |
| Após 3 falhas | Mensagem vai para a DLQ |

Esse padrão é chamado de **Exponential Backoff** e é uma boa prática para evitar sobrecarregar um serviço externo que pode estar temporariamente indisponível.

### O cabeçalho `x-death`

Quando uma mensagem chega na DLQ, o RabbitMQ adiciona automaticamente um cabeçalho `x-death` a ela. Esse cabeçalho contém informações valiosas para diagnóstico:

- **`queue`**: de qual fila a mensagem veio.
- **`reason`**: por que foi para a DLQ (`rejected`, `expired`, `maxlen`).
- **`count`**: quantas vezes a mensagem foi rejeitada.
- **`time`**: quando ocorreu a rejeição.

No `DlqConsumer.java`, você pode acessar esse cabeçalho via `message.getMessageProperties().getHeaders()`.

---

## Próximos Passos para Evoluir o Projeto

Depois de fazer tudo funcionar, aqui estão algumas ideias para aprofundar ainda mais o aprendizado:

| Evolução                                              | O que aprender                                                                           |
|-------------------------------------------------------|------------------------------------------------------------------------------------------|
| Adicionar banco de dados (PostgreSQL)                 | Persistir o estado dos pedidos e atualizar de `QUEUED` para `PROCESSED` ou `FAILED`      |
| Implementar múltiplas instâncias do `order-processor` | Observar como o RabbitMQ distribui as mensagens entre consumidores (competing consumers) |
| Criar uma fila de prioridade                          | Pedidos VIP processados antes dos normais com `x-max-priority`                           |
| Adicionar uma fila de notificações separada           | Separar o processamento de pagamento da notificação em filas independentes               |
| Implementar o padrão Saga                             | Coordenar transações distribuídas entre múltiplos serviços via mensagens                 |
| Usar o Spring Retry com `@Retryable`                  | Alternativa ao retry configurado no listener, com mais flexibilidade                     |
| Monitorar com Prometheus + Grafana                    | Criar dashboards de métricas de filas (mensagens por segundo, tamanho da fila, etc.)     |
| Criar Workers                                         | Entender o conceito de e necessidade de workers                                          |

---

## Referências

- [Documentação oficial do RabbitMQ](https://www.rabbitmq.com/documentation.html)
- [Spring AMQP Reference Documentation](https://docs.spring.io/spring-amqp/docs/current/reference/html/)
- [RabbitMQ Dead Letter Exchanges](https://www.rabbitmq.com/dlx.html)
- [Spring Boot com RabbitMQ — Guia oficial](https://spring.io/guides/gs/messaging-rabbitmq/)
- [Padrão Competing Consumers — Microsoft Azure Architecture](https://learn.microsoft.com/en-us/azure/architecture/patterns/competing-consumers)
