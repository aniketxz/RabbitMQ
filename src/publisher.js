import { AMQPClient } from '@cloudamqp/amqp-client'
import 'dotenv/config'

async function startPublisher() {
	try {
		const cloudAMQPURL = process.env.CLOUDAMQP_URL
		const connection = new AMQPClient(cloudAMQPURL)
		await connection.connect() // connect to broker
		const channel = await connection.channel() // open a channel
		console.log('[✅] Connection over channel established')

    await channel.exchangeDeclare('emails', 'direct') // create/confirm exchange
		const q = await channel.queueDeclare('email.notifications') // create/confirm queue
    await channel.queueBind(q.name, 'emails', 'notification') // bind queue to exchange with routing key
    await channel.queueBind(q.name, 'emails', 'resetpassword') // binding 2 for resetpassword

		async function sendToQueue(routingKey, email, name, body) {
			const message = { email, name, body, type: routingKey }
			const jsonMessage = JSON.stringify(message)
			await channel.basicPublish('emails', routingKey, jsonMessage) // publish(exchange, routingKey, body)
			console.log('[📥] Message sent to queue', message)
		}

		await sendToQueue(
			'notification',
			'example@example.com',
			'John Doe',
			'Your order has been received',
		)
		await sendToQueue(
			'notification',
			'example@example.com',
			'Jane Doe',
			'The product is back in stock',
		)
		await sendToQueue(
			'resetpassword',
			'example@example.com',
			'Willem Dafoe',
			'Here is your new password',
		)

		setTimeout(() => {
			connection.close()
			console.log('[❎] Connection closed')
			process.exit(0)
		}, 500)
	} catch (error) {
		console.error(error)
		setTimeout(startPublisher, 3000) // retry on failure
	}
}

startPublisher()
