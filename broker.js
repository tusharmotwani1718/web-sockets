// This is a tiny pub-sub broker that is connected with our websocket servers.

// The main goal is to transfer messages to all the clients connected to different web socket servers. So that the clients remain in sync

// Data shape or protocol (JSON messages shape):

/*

1. Server -> Broker (Subscribe) ----> {type: "subscribe", channel}
2. Server -> Broker (Publish) -----> {type: "publish", channel, data(message)}
3. Broker -> Server -----> {type: "message", channel, data(message)}

*/

import { WebSocketServer, WebSocket } from "ws";

const BROKER_PORT = process.env.BROKER_PORT ?? 4000;


// channels -> subscribed connections (socket servers) map, used by the broker to publish data for a channel
const channels = new Map();


const brokerServer = new WebSocketServer({ port: BROKER_PORT });

brokerServer.on("connection", (socketServer, request) => {
    const who = `${request.socket.remoteAddress}:${request.socket.remotePort}`;
    console.log(`server connected to broker : ${who}`);


    socketServer.on("message", (message) => {
        const parsed = JSON.parse(message.toString());

        const { type, channel } = parsed;

        if (!type || !channel) {
            throw new Error("type and channel are required");
        }

        switch (type) {
            case "subscribe": {
                if (!channels.has(message.channel)) {
                    channels.set(message.channel, new Set()) // create a new channel with no subscribed servers
                };
                channels.get(message.channel).add(socketServer);
                console.log(`${who} subscribed to "${message.channel}" (${channels.get(message.channel).size} subscribers)`);
                break;
            };
            case "publish": {
                const subscribers = channels.get(message.channel) ?? new Set();
                console.log(`publish on "${message.channel}" from ${who} → ${subscribers.size} subscriber(s)`);

                const out = JSON.stringify({ type: "message", channel: message.channel, data: message.data });
                for (const sub of subscribers) {
                    // Note: this includes the publisher itself.
                    if (sub.readyState === WebSocket.OPEN) sub.send(out);
                }
                break;
            };
            default: {
                throw new Error('Invalid message type');
            }

        }


    })

    socketServer.on("close", () => {
        channels.forEach((ch) => {
            ch.socketServer.map((socketS) => {
                ch.socketServer.delete(socketS);
            })
        })
    })
})

brokerServer.on("close", () => {
    channels.clear();
})