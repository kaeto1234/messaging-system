<?php

namespace App\Console\Commands;

use Illuminate\Console\Command;
use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Message\AMQPMessage;

class SendMessageCommand extends Command
{
    protected $signature = 'rabbitmq:send {message}';
    protected $description = 'Kirim pesan ke RabbitMQ queue';

    public function handle()
    {
        $connection = new AMQPStreamConnection('localhost', 5672, 'guest', 'guest');
        $channel = $connection->channel();
        
        $channel->queue_declare('task_queue', false, true, false, false);
        
        $message = $this->argument('message');
        
        $msg = new AMQPMessage(
            json_encode([
                'content' => $message,
                'timestamp' => now()->toDateTimeString(),
                'sender' => gethostname()
            ]),
            ['delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT]
        );
        
        $channel->basic_publish($msg, '', 'task_queue');
        
        $this->info("Pesan terkirim: " . $message);
        
        $channel->close();
        $connection->close();
    }
}