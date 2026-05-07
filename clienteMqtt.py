import asyncio, ssl, certifi, logging, os
import aiomqtt

logging.basicConfig(format='%(asctime)s - cliente mqtt - [%(taskName)s] - %(levelname)s:%(message)s', level=logging.INFO, datefmt='%d/%m/%Y %H:%M:%S %z')

async def contar(estado):
    while True:
        await asyncio.sleep(3)
        estado["contador"] += 1
        logging.info(f"Se incrementó el contador")


async def publish(client, estado):
    topico_destino = os.environ['TOPICO2']

    while True:
        mensaje = f"Contador = {estado['contador']}"
        logging.info(f"Publicando en {topico_destino}: {mensaje}")

        await client.publish(topico_destino, payload=mensaje, qos=1)
    
        await asyncio.sleep(5)

async def messages(client):
    await client.subscribe(os.environ['TOPICO1'])
    await client.subscribe(os.environ['TOPICO2'])
    
    async for message in client.messages:
        logging.info(str(message.topic) + " recibido: " + message.payload.decode("utf-8"))

async def main():
    tls_context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    tls_context.verify_mode = ssl.CERT_REQUIRED
    tls_context.check_hostname = True
    tls_context.load_default_certs()
    
    estado = {"contador": 0}

    async with aiomqtt.Client(
        os.environ['SERVIDOR'],
        port=8883,
        tls_context=tls_context,
    ) as client:

        task1 = asyncio.create_task(messages(client), name="Recibir")
        task2 = asyncio.create_task(contar(estado), name="Contador")
        task3 = asyncio.create_task(publish(client, estado), name="Publicar")

        await asyncio.gather(task1, task2, task3)

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.info("Tecla de interrupción detectada. Saliendo del programa...")
