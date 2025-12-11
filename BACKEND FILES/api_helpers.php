<?php

$origin = $_SERVER['HTTP_origin'] ?? '*';
header("Access-Control-Allow-Origin: $origin");
header("Access-Control-Allow-Credentials: true");
header("Access-Control-Allow-Methods: GET, POST, OPTIONS");
header("Access-Control-Allow-Headers: Content-Type, Authorization, X-Requested-With");
header("Content-Type: application/json; charset=utf-8");

if ($_SERVER['REQUEST_METHOD'] === 'OPTIONS') {
    http_response_code(200);
    exit;
}

function json_response(array $data, int $code = 200): never {
    http_response_code($code);
    echo json_encode($data);
    exit;
}

function get_json_input(): ?array {
    $raw = file_get_contents('php://input');
    if (empty($raw)) {
        return null;
    }
    return json_decode($raw, true);
}

function sendLog($source, $message, $level = 'INFO') {

    if (!defined('RABBIT_HOST')) require_once('config.php');

    try {
        $connection = new \PhpAmqpLib\Connection\AMQPStreamConnection(RABBIT_HOST, RABBIT_PORT, RABBIT_USER, RABBIT_PASS, RABBIT_VHOST);
        $channel = $connection->channel();
        $channel->queue_declare('logQueue', false, true, false, false);

        $payload = json_encode([
            'source' => $source,
            'message' => $message,
            'level' => $level
        ]);

        $msg = new \PhpAmqpLib\Message\AMQPMessage($payload);
        $channel->basic_publish($msg, '', 'logQueue');

        $channel->close();
        $connection->close();
    } catch (Exception $e) {
        error_log("Failed to send log to RabbitMQ: " . $e->getMessage());
    }
}

