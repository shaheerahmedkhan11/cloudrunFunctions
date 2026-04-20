// cloud-function/index.js

const { onMessagePublished } = require('firebase-functions/v2/pubsub');
const { initializeApp } = require('firebase-admin/app');
const { getFirestore, FieldValue } = require('firebase-admin/firestore');

initializeApp();
const db = getFirestore();

// ---------- Config ----------
const TOPIC_NAME = 'user-events';
const REGION = 'us-central1';

// ---------- Main Handler ----------
exports.handleUserEvent = onMessagePublished(
    {
        topic: TOPIC_NAME,
        region: REGION,
        retry: true,          // retry on failure (important)
        concurrency: 50,      // safer default than 80
    },
    async (event) => {
        const messageId = event.data.message.messageId;

        // Decode base64
        const raw = Buffer.from(
            event.data.message.data,
            'base64'
        ).toString('utf8');

        let payload;

        try {
            payload = JSON.parse(raw);
        } catch (err) {
            console.error('❌ Invalid JSON payload:', raw);
            return; // don't retry bad payloads
        }

        const { eventType, timestamp, ...data } = payload;

        console.log(`📩 [${messageId}] Processing ${eventType}`);

        try {
            switch (eventType) {
                case 'user.created':
                    await handleUserCreated(data, timestamp, messageId);
                    break;

                case 'order.created': // 🔥 fixed mismatch
                    await handleOrderCreated(data, timestamp, messageId);
                    break;

                default:
                    console.warn(`⚠️ Unknown eventType: ${eventType}`);
            }

        } catch (err) {
            console.error(`❌ Error processing ${eventType}:`, err);
            throw err; // trigger retry
        }
    }
);

// ---------- Handlers ----------

// ✅ Idempotent user creation
async function handleUserCreated({ userId, email, name }, timestamp, messageId) {
    const eventRef = db.collection('events').doc(messageId);
    const userRef = db.collection('users').doc(userId);

    const doc = await eventRef.get();

    // Prevent duplicate processing (VERY IMPORTANT)
    if (doc.exists) {
        console.log(`⚠️ Duplicate event skipped: ${messageId}`);
        return;
    }

    const batch = db.batch();

    batch.set(eventRef, {
        type: 'user.created',
        userId,
        email,
        name,
        occurredAt: timestamp,
        processedAt: FieldValue.serverTimestamp(),
    });

    batch.set(userRef, {
        email,
        name,
        status: 'active',
        createdAt: FieldValue.serverTimestamp(),
    });

    await batch.commit();

    console.log(`✅ User ${userId} stored`);
}

// ✅ Idempotent order creation
async function handleOrderCreated(
    { orderId, userId, items, amount },
    timestamp,
    messageId
) {
    const eventRef = db.collection('events').doc(messageId);
    const orderRef = db.collection('orders').doc(orderId);

    const doc = await eventRef.get();

    if (doc.exists) {
        console.log(`⚠️ Duplicate event skipped: ${messageId}`);
        return;
    }

    const batch = db.batch();

    batch.set(eventRef, {
        type: 'order.created',
        orderId,
        userId,
        amount,
        itemCount: Array.isArray(items) ? items.length : 0,
        occurredAt: timestamp,
        processedAt: FieldValue.serverTimestamp(),
    });

    batch.set(orderRef, {
        userId,
        items: items || [],
        amount,
        status: 'pending',
        createdAt: FieldValue.serverTimestamp(),
    });

    await batch.commit();

    console.log(`✅ Order ${orderId} stored`);
}