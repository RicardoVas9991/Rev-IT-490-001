#!/usr/bin/php
<?php
require_once __DIR__ . '/vendor/autoload.php';
require_once('config.php');
require_once('mysqlconnect.php');
require_once('logger.php'); 

use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Message\AMQPMessage;

echo "Auth Worker Starting..." . PHP_EOL;

// Database connection check
if ($mydb->connect_errno != 0) {
    echo "Failed to connect to database: " . $mydb->connect_error . PHP_EOL;
    sendLog('AuthWorker', "Database Connection Failed: " . $mydb->connect_error, 'CRITICAL');
    exit(1);
}

/*
|--------------------------------------------------------------------------
| Registration
|--------------------------------------------------------------------------
*/
function doRegister($username, $password, $email)
{
    global $mydb;

    $stmt = $mydb->prepare("SELECT * FROM users WHERE username = ? LIMIT 1");
    $stmt->bind_param("s", $username);
    $stmt->execute();
    $stmt->store_result();

    if ($stmt->num_rows > 0) {
        $stmt->close();
        sendLog('AuthWorker', "Registration failed: User $username already exists", 'INFO');
        return ["returnCode" => 1, "message" => "Username already exists"];
    }
    $stmt->close();

    $hashed_password = password_hash($password, PASSWORD_BCRYPT);
    $stmt = $mydb->prepare("INSERT INTO users (username, password, email) VALUES(?, ?, ?)");
    $stmt->bind_param("sss", $username, $hashed_password, $email);

    if (!$stmt->execute()) {
        sendLog('AuthWorker', "Registration DB Error: " . $stmt->error, 'ERROR');
        return ["returnCode" => 1, "message" => "Registration failed: " . $stmt->error];
    }

    $stmt->close();
    sendLog('AuthWorker', "New user registered: $username", 'INFO');
    return ["returnCode" => 0, "message" => "Registration successful"];
}

/*
|--------------------------------------------------------------------------
| Login
|--------------------------------------------------------------------------
*/
function doLogin($username, $password)
{
    global $mydb;

    $stmt = $mydb->prepare("SELECT password FROM users WHERE username = ? LIMIT 1");
    $stmt->bind_param("s", $username);
    $stmt->execute();
    $stmt->bind_result($hashed_password);
    $stmt->fetch();
    $stmt->close();

    if (!$hashed_password) {
        sendLog('AuthWorker', "Failed login: User $username not found", 'WARNING');
        return ["returnCode" => 1, "message" => "User not found"];
    }

    if (!password_verify($password, $hashed_password)) {
        sendLog('AuthWorker', "Failed login: Invalid password for $username", 'WARNING');
        return ["returnCode" => 1, "message" => "Invalid password"];
    }

    // Session Creation
    $session_id = bin2hex(random_bytes(16));
    $auth_token = bin2hex(random_bytes(32));
    $expiration = date('Y-m-d H:i:s', time() + 3600);

    $stmt = $mydb->prepare("INSERT INTO user_cookies(session_id, username, auth_token, expiration_time) VALUES(?, ?, ?, ?)");
    $stmt->bind_param("ssss", $session_id, $username, $auth_token, $expiration);

    if (!$stmt->execute()) {
        sendLog('AuthWorker', "Session DB Error: " . $stmt->error, 'ERROR');
        return ["returnCode" => 1, "message" => "Failed to create session"];
    }
    $stmt->close();

    sendLog('AuthWorker', "User $username logged in successfully.", 'INFO');

    return [
        "returnCode" => 0,
        "message" => "Login successful",
        "session" => [
            "session_id" => $session_id,
            "auth_token" => $auth_token,
            "expires" => $expiration
        ]
    ];
}

/*
|--------------------------------------------------------------------------
| Session Validation
|--------------------------------------------------------------------------
*/
function doValidate($sessionId, $authToken)
{
    global $mydb;

    $stmt = $mydb->prepare("SELECT username FROM user_cookies WHERE session_id = ? AND auth_token = ? AND expiration_time > NOW()");
    $stmt->bind_param("ss", $sessionId, $authToken);
    $stmt->execute();
    $stmt->store_result();

    $isValid = $stmt->num_rows > 0;
    $stmt->close();

    return $isValid ? ["returnCode" => 0, "message" => "Valid session"] 
                    : ["returnCode" => 1, "message" => "Invalid session"];
}

function requestProcessor($request)
{
    echo "Processing request: " . ($request['type'] ?? 'unknown') . PHP_EOL;
    if (!isset($request['type'])) {
        return ["returnCode" => 1, "message" => "No type provided"];
    }
    switch ($request['type']) {
        case "register":
            return doRegister($request['username'], $request['password'], $request['email']);
        case "login":
            return doLogin($request['username'], $request['password']);
        case "validate_session":
            return doValidate($request['sessionId'], $request['authToken']);
        default:
            return ["returnCode" => 1, "message" => "Invalid request type"];
    }
}

// RabbitMQ Setup
$ini_file = "testRabbitMQ.ini";
if (!file_exists($ini_file)) {
    die("Error: Configuration file '$ini_file' not found.\n");
}
$params = parse_ini_file($ini_file, true);
$config = $params['testServer']; 

try {
    $connection = new AMQPStreamConnection($config['BROKER_HOST'], $config['BROKER_PORT'], $config['USER'], $config['PASSWORD'], $config['VHOST']);
    $channel = $connection->channel();
} catch (\Exception $e) {
    echo "Failed to connect: " . $e->getMessage() . PHP_EOL;
    exit(1);
}

$channel->queue_declare($config['QUEUE'], false, true, false, false);
echo "Auth Worker Listening on {$config['QUEUE']}..." . PHP_EOL;

$callback = function(AMQPMessage $msg) use ($channel) {
    echo "Received: " . $msg->body . PHP_EOL;
    $data = json_decode($msg->body, true);

    if ($data) {
        $result = requestProcessor($data);
        
        $responseMsg = new AMQPMessage(
            json_encode($result),
            ['correlation_id' => $msg->get('correlation_id')]
        );

        $channel->basic_publish($responseMsg, '', $msg->get('reply_to'));
    }
    $msg->ack();
};

$channel->basic_consume($config['QUEUE'], '', false, false, false, false, $callback);

while ($channel->is_consuming()) {
    $channel->wait();
}

$channel->close();
$connection->close();
?>
