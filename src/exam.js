import { AMQPClient } from '@cloudamqp/amqp-client'
import 'dotenv/config'

const EXCHANGE = 'exchange.c65031f2-2018-441a-8787-f5e83e729532'
const ROUTING_KEY = 'c65031f2-2018-441a-8787-f5e83e729532'
const QUEUE = 'exam'
const message = 'Hi CloudAMQP, this was fun!'

async function startPublisher() {
	try {
		const cloudAMQPURL = process.env.CLOUDAMQP_URL
		const connection = new AMQPClient(cloudAMQPURL)
		await connection.connect()
		const channel = await connection.channel()
		console.log('[✅ Connection over channel established]')

		await channel.exchangeDeclare(EXCHANGE, 'direct')
		await channel.queueBind(QUEUE, EXCHANGE, ROUTING_KEY)

		await channel.basicPublish(EXCHANGE, ROUTING_KEY, message, {
			deliveryMode: 2,
		})
		console.log('[✅] Message sent to queue', message)

		// cleanup
		await channel.queueUnbind(QUEUE, EXCHANGE, ROUTING_KEY)
		await channel.exchangeDelete(EXCHANGE)
		console.log('[✅] Exchange and binding removed')

		await connection.close()
		console.log('[❎] Connection closed')
		process.exit(0)
	} catch (error) {
		console.error(error)
		setTimeout(startPublisher, 3000)
	}
}

startPublisher()
