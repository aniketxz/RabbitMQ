import { AMQPClient } from '@cloudamqp/amqp-client'
import 'dotenv/config'

async function startConsumer() {
	const cloudAMQPURL = process.env.CLOUDAMQP_URL
	const connection = new AMQPClient(cloudAMQPURL)
	await connection.connect() // connect to broker
	const channel = await connection.channel() // open a channel
	console.log('[✅] Connection over channel established')

	const q = await channel.queueDeclare('email.notifications') // create/confirm queue
	let counter = 0

	await channel.basicConsume(q.name, { noAck: false }, async (msg) => {
		try {
			const message = JSON.parse(msg.bodyToString())
			console.log(`[📤] Message received (${++counter})`, message)

			// branch on message type since this queue now carries both kinds
			if (message.type === 'resetpassword') {
				console.log('[🔑] Handling password reset email for', message.email)
				// ...reset-password specific logic
			} else if (message.type === 'notification') {
				console.log('[🔔] Handling notification email for', message.email)
				// ...notification specific logic
			}

			// tell broker message was handled
			await msg.ack()
		} catch (error) {
			console.error(error)
		}
	})

	process.on('SIGINT', () => {
		channel.close()
		connection.close()
		console.log('[❎] Connection closed')
		process.exit(0)
	})
}

startConsumer().catch(console.error)
