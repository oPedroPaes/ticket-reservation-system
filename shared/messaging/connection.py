"""Lifecycle das conexoes e canais AMQP."""

import asyncio

import aio_pika


class AMQPConnection:
    def __init__(
        self,
        *,
        url: str,
        connect_timeout: float = 5,
        reconnect_interval: float = 2,
        heartbeat: int = 30,
        prefetch_count: int = 20,
    ) -> None:
        self._url = url
        self._connect_timeout = connect_timeout
        self._reconnect_interval = reconnect_interval
        self._heartbeat = heartbeat
        self._prefetch_count = prefetch_count

        self.connection = None
        self.publisher_channel = None
        self.consumer_channel = None

    async def __aenter__(self):
        try:
            async with asyncio.timeout(self._connect_timeout):
                self.connection = await aio_pika.connect_robust(
                    self._url,
                    timeout=self._connect_timeout,
                    reconnect_interval=self._reconnect_interval,
                    heartbeat=self._heartbeat,
                    fail_fast=True,
                )

                self.publisher_channel = await self.connection.channel(
                    publisher_confirms=True,
                    on_return_raises=True,
                )

                self.consumer_channel = await self.connection.channel(
                    publisher_confirms=False,
                )

                await self.consumer_channel.set_qos(
                    prefetch_count=self._prefetch_count,
                )

        except BaseException:
            await self.close()
            raise

        return self

    async def close(self) -> None:
        connection = self.connection

        self.connection = None
        self.publisher_channel = None
        self.consumer_channel = None

        if connection is not None and not connection.is_closed:
            await connection.close()

    async def __aexit__(self, exc_type, exc, traceback):
        await self.close()
