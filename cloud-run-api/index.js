const express = require('express');
const { PubSub } = require('@google-cloud/pubsub');

const app = express();
app.use(express.json());

// Config
const pubSubClient = new PubSub();
const topicName = process.env.PUBSUB_TOPIC || 'user-events';
const PORT = process.env.PORT || 8080;

// ---------- Utility: Ensure Topic Exists ----------
async function ensureTopicExists() {
    const topic = pubSubClient.topic(topicName);
    const [exists] = await topic.exists();

    if (!exists) {
        await pubSubClient.createTopic(topicName);
        console.log(`✅ Topic '${topicName}' created`);
    } else {
        console.log(`ℹ️ Topic '${topicName}' already exists`);
    }
}

// ---------- Utility: Publish Event ----------
async function publishEvent(eventType, data) {
    const message = {
        eventType,
        timestamp: new Date().toISOString(),
        ...data,
    };

    try {
        const messageId = await pubSubClient
            .topic(topicName)
            .publishMessage({
                data: Buffer.from(JSON.stringify(message)),
                attributes: { eventType }
            });

        console.log(`📨 Published ${eventType} → ${messageId}`);
        return messageId;

    } catch (err) {
        console.error('❌ Pub/Sub publish failed:', err);
        throw err;
    }
}

// ---------- Routes ----------

// Create User
app.post('/users', async (req, res) => {
    try {
        const { name, email } = req.body;

        if (!name || !email) {
            return res.status(400).json({
                error: 'Name and email are required'
            });
        }

        const userId = `usr_${Date.now()}`;

        await publishEvent('user.created', {
            userId,
            name,
            email
        });

        res.status(201).json({
            message: 'User created and event published',
            userId
        });

    } catch (err) {
        res.status(500).json({
            error: 'Internal server error'
        });
    }
});

// Create Order
app.post('/orders', async (req, res) => {
    try {
        const { userId, items, amount } = req.body;

        if (!userId || !Array.isArray(items) || items.length === 0 || !amount) {
            return res.status(400).json({
                error: 'userId, non-empty items array, and amount are required'
            });
        }

        const orderId = `ord_${Date.now()}`;

        await publishEvent('order.created', {
            orderId,
            userId,
            items,
            amount
        });

        res.status(201).json({
            message: 'Order created and event published',
            orderId
        });

    } catch (err) {
        res.status(500).json({
            error: 'Internal server error'
        });
    }
});

// Health Check (required for Cloud Run)
app.get('/health', (_, res) => {
    res.status(200).json({ status: 'ok' });
});

// ---------- Start Server ----------
async function startServer() {
    try {
        await ensureTopicExists();

        app.listen(PORT, () => {
            console.log(`🚀 Server running on port ${PORT}`);
        });

    } catch (err) {
        console.error('❌ Failed to start server:', err);
        process.exit(1);
    }
}

startServer();