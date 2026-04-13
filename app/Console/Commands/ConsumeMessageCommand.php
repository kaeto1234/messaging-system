<?php

namespace App\Console\Commands;

use Illuminate\Console\Command;
use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Message\AMQPMessage;

class ConsumeMessageCommand extends Command
{
    protected $signature = 'rabbitmq:consume';
    protected $description = 'Konsumsi pesan dari RabbitMQ queue';

    public function handle()
    {
        $connection = new AMQPStreamConnection('localhost', 5672, 'guest', 'guest');
        $channel = $connection->channel();
        
        $channel->queue_declare('task_queue', false, true, false, false);
        
        $this->info('Menunggu pesan... (Press Ctrl+C to stop)');
        
        $callback = function (AMQPMessage $msg) {
            $data = json_decode($msg->getBody(), true);
            
            $this->info(" Pesan diterima: " . $data['content']);
            $this->info("   Pengirim: " . $data['sender']);
            $this->info("   Waktu: " . $data['timestamp']);
            $this->info("   Diproses oleh: " . gethostname());
            $this->info("---");
            
            sleep(2);
            
            $msg->ack();
            $this->info(" Pesan selesai diproses");
        };
        
        $channel->basic_consume('task_queue', '', false, false, false, false, $callback);
        
        while ($channel->is_consuming()) {
            $channel->wait();
        }
        
        $channel->close();
        $connection->close();
    }
}