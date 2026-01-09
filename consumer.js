// consumer.js
const { Kafka } = require('kafkajs');
const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const mysql = require('mysql2/promise');
const { createAdapter } = require('@socket.io/redis-adapter');
const { createClient } = require('redis');
const bodyParser = require('body-parser');

// --- 1. CONFIG ---
const KAFKA_BROKER = process.env.KAFKA_BROKER || 'localhost:9092';
const PORT = 3000;
const delay = ms => new Promise(resolve => setTimeout(resolve, ms));

// Redis history
const REDIS_HISTORY_KEY = 'notification_history';
const MAX_HISTORY = 10;

// --- 2. MYSQL ---
// IMPORTANT: în Docker, folosește numele service-ului din docker-compose: "mysql"
const dbConfig = {
  host: 'mysql',
  user: 'root',
  password: 'root_password',
  database: 'notificari_db',
  waitForConnections: true,
  connectionLimit: 10
};

const pool = mysql.createPool(dbConfig);

const getSubscribedUsers = async (topic) => {
  try {
    const query = 'SELECT user_id FROM subscriptions WHERE topic = ?';
    const [rows] = await pool.query(query, [topic]);
    return rows.map(row => `user-${row.user_id}`);
  } catch (error) {
    console.error('Eroare MySQL la interogare abonamente:', error.message);
    return [];
  }
};

const updateSubscription = async (userId, topic, action) => {
  try {
    const numericUserId = parseInt(userId.split('-')[1]);

    if (action === 'subscribe') {
      const query = 'INSERT INTO subscriptions (user_id, topic) VALUES (?, ?) ON DUPLICATE KEY UPDATE topic=topic';
      await pool.query(query, [numericUserId, topic]);
      console.log(`[DB] Utilizatorul ${numericUserId} s-a ABONAT la ${topic}.`);
    } else if (action === 'unsubscribe') {
      const query = 'DELETE FROM subscriptions WHERE user_id = ? AND topic = ?';
      await pool.query(query, [numericUserId, topic]);
      console.log(`[DB] Utilizatorul ${numericUserId} s-a DEZABONAT de la ${topic}.`);
    }

    return { success: true };
  } catch (e) {
    console.error(`[DB] Eroare la actualizarea abonamentului:`, e.message);
    return { success: false, error: e.message };
  }
};

// --- 3. EXPRESS + SOCKET.IO ---
const app = express();
app.use(bodyParser.json());

app.use(function(req, res, next) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  next();
});

const server = http.createServer(app);

const io = new Server(server, {
  cors: { origin: "*", methods: ["GET", "POST"] }
});

server.listen(PORT, () => {
  console.log(`Serverul WebSocket rulează pe http://localhost:${PORT}`);
});

// --- AUTH ROUTES ---
app.post('/register', async (req, res) => {
  const { username, password } = req.body;
  if (!username || !password) return res.status(400).send({ message: "Username și Parolă sunt necesare." });

  try {
    const [existingUser] = await pool.query('SELECT id FROM users WHERE username = ?', [username]);
    if (existingUser.length > 0) {
      return res.status(409).send({ success: false, message: "Numele de utilizator este deja folosit." });
    }

    const [result] = await pool.query('INSERT INTO users (username, password) VALUES (?, ?)', [username, password]);
    const newUserId = result.insertId;

    console.log(`[AUTH] Utilizator nou înregistrat: ${username} (ID: ${newUserId})`);

    res.status(201).send({
      success: true,
      message: "Cont creat cu succes.",
      userId: `user-${newUserId}`
    });
  } catch (e) {
    console.error('[AUTH] Eroare la înregistrare:', e.message);
    res.status(500).send({ success: false, message: "Eroare la server la crearea contului." });
  }
});

app.post('/login', async (req, res) => {
  const { username, password } = req.body;
  if (!username || !password) return res.status(400).send({ success: false, message: "Username și Parolă sunt necesare." });

  try {
    const query = 'SELECT id FROM users WHERE username = ? AND password = ?';
    const [rows] = await pool.query(query, [username, password]);

    if (rows.length === 1) {
      const userId = rows[0].id;
      console.log(`[AUTH] Autentificare reușită pentru: ${username} (ID: ${userId})`);
      res.send({ success: true, message: "Autentificare reușită.", userId: `user-${userId}` });
    } else {
      res.status(401).send({ success: false, message: "Username sau parolă incorecte." });
    }
  } catch (e) {
    console.error('[AUTH] Eroare la autentificare:', e.message);
    res.status(500).send({ success: false, message: "Eroare la server la autentificare." });
  }
});

// --- 4. REDIS ADAPTER + HISTORY ---
const pubClient = createClient({ url: "redis://redis_cache:6379" });
const subClient = pubClient.duplicate();

(async () => {
  try {
    await pubClient.connect();
    await subClient.connect();
    io.adapter(createAdapter(pubClient, subClient));
    console.log("✅ Socket.IO Adapter (Redis) conectat.");
  } catch (e) {
    console.error("❌ Redis Adapter failed:", e.message);
  }
})();

async function sendTopicHistory(socket, assignedUserId, topic) {
  try {
    const key = `${REDIS_HISTORY_KEY}:${topic}`; // ex notification_history:topic-stiri
    const history = await pubClient.lRange(key, 0, MAX_HISTORY - 1);
    const parsed = history.map(item => JSON.parse(item));

    socket.emit('historicalNotifications', { topic, items: parsed });
    console.log(`[REDIS] Istoric de ${parsed.length} notificări trimis către ${assignedUserId} pentru ${topic}.`);
  } catch (e) {
    console.error(`[REDIS] Eroare la istoricul topicului ${topic}:`, e.message);
  }
}

io.on('connection', (socket) => {
  const assignedUserId = socket.handshake.auth.userId;

  if (!assignedUserId || !assignedUserId.startsWith('user-')) {
    console.log(`[AUTH] Client neidentificat (${socket.id}). Deconectare forțată.`);
    return socket.disconnect();
  }

  const numericUserId = assignedUserId.split('-')[1];
  socket.join(assignedUserId);

  console.log(`[ROOMS] Client nou (${socket.id}). ID: ${assignedUserId} alocat camerei.`);

  socket.on('disconnect', () => {
    console.log(`[ROOMS] Utilizator ${assignedUserId} deconectat.`);
  });

  socket.on('manageSubscription', async (data) => {
    const { userId, topic, action } = data;

    if (!['subscribe', 'unsubscribe'].includes(action) || !userId || !topic) {
      return console.warn('Comandă invalidă de abonament:', data);
    }

    const result = await updateSubscription(userId, topic, action);

    if (result.success) {
      socket.emit('subscriptionStatus', {
        success: true,
        topic,
        action,
        message: `Abonament ${action.toUpperCase()} la ${topic} reușit.`
      });

      // TRIMITE ISTORIC INSTANT CÂND USER SE ABONEAZĂ
      if (action === 'subscribe') {
        await sendTopicHistory(socket, assignedUserId, topic);
      }
    } else {
      socket.emit('subscriptionStatus', {
        success: false,
        topic,
        action,
        message: `Eroare la ${action} la ${topic}.`
      });
    }
  });

  socket.on('requestSubscriptionStatus', async () => {
    try {
      const query = 'SELECT topic FROM subscriptions WHERE user_id = ?';
      const [rows] = await pool.query(query, [numericUserId]);
      const subscribedTopics = rows.map(row => row.topic);

      socket.emit('currentSubscriptionStatus', {
        userId: assignedUserId,
        topics: subscribedTopics
      });

      console.log(`[DB] Stare abonamente trimisă pentru ${assignedUserId}: ${subscribedTopics.join(', ')}`);
    } catch (e) {
      console.error(`Eroare la preluarea stării pentru ${assignedUserId}:`, e.message);
    }
  });

  // CERE ISTORIC DOAR DACĂ SE SPECIFICĂ TOPIC
  socket.on('requestHistoricalNotifications', async ({ topic } = {}) => {
    if (!topic) {
      // user nou/neabonat -> nu trimitem istoric global
      return socket.emit('historicalNotifications', { topic: null, items: [] });
    }
    await sendTopicHistory(socket, assignedUserId, topic);
  });
});

// --- 5. KAFKA CONSUMER ---
const kafka = new Kafka({ clientId: 'serviciu-livrare', brokers: [KAFKA_BROKER] });
const consumer = kafka.consumer({ groupId: 'notificari-group-1' });

const run = async () => {
  // MySQL retry
  let dbConnected = false;
  while (!dbConnected) {
    try {
      await pool.query('SELECT 1');
      console.log('✅ Conexiune MySQL reușită!');
      dbConnected = true;
    } catch (e) {
      console.error('❌ Așteaptă MySQL. Se reîncearcă în 5 secunde...');
      await delay(5000);
    }
  }

  // Kafka retry
  while (true) {
    try {
      await consumer.connect();
      console.log('✅ Consumator Kafka conectat.');
      break;
    } catch (error) {
      console.error(`❌ Eroare la conectarea Consumatorului Kafka. Se reîncearcă în 3 secunde...`);
      await delay(3000);
    }
  }

  // fromBeginning: false e OK pentru live; tu îl poți pune true doar la test
  await consumer.subscribe({ topic: 'topic-stiri', fromBeginning: false });
  await consumer.subscribe({ topic: 'topic-sport', fromBeginning: false });
  await consumer.subscribe({ topic: 'topic-tehnologie', fromBeginning: false });
  await consumer.subscribe({ topic: 'topic-vreme', fromBeginning: false });

  console.log('Consumator Kafka abonat la topicuri. Așteaptă mesaje...');

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      try {
        const data = JSON.parse(message.value.toString());

        const notification = {
          channel: topic.split('-')[1].toUpperCase(),
          title: data.titlu,
          content: data.continut,
          link: data.link,
          timestamp: new Date().toLocaleTimeString()
        };

        const cacheJson = JSON.stringify(notification);

        // Salvare per topic
        const topicKey = `${REDIS_HISTORY_KEY}:${topic}`;
        await pubClient.lPush(topicKey, cacheJson);
        await pubClient.lTrim(topicKey, 0, MAX_HISTORY - 1);

        // (opțional) salvare globală
        await pubClient.lPush(REDIS_HISTORY_KEY, cacheJson);
        await pubClient.lTrim(REDIS_HISTORY_KEY, 0, MAX_HISTORY - 1);

        const usersToNotify = await getSubscribedUsers(topic);
        console.log(`\n[Kafka] Mesaj primit pe ${topic}: ${data.titlu}. Vizează (BD): ${usersToNotify.join(', ')}`);

        let notificationsSent = 0;
        usersToNotify.forEach(userId => {
          io.to(userId).emit('newNotification', { ...notification, topic }); // includem topic
          notificationsSent++;
        });

        console.log(`[SOCKET.IO] Notificări livrate selectiv către ${notificationsSent} clienți.`);
      } catch (error) {
        console.error("Eroare la procesare:", error);
      }
    },
  });
};

run().catch(console.error);
