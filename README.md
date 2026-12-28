# Family Queens

A queens puzzle race for three players. One queen in every row, column and colour, and no two touching.

Open the site, tap **Start a new family**, then send the link to the other two.

## How it works

- `index.html` is the whole game, with 600 levels.
- `net.js` shares the scores between phones through free public MQTT relays. Everything is encrypted with the family key, which sits in the link after `#room-` and is never sent to GitHub or the relays.
- Every phone keeps a full copy of the scores.
- `mqtt.min.js` is [MQTT.js](https://github.com/mqttjs/MQTT.js) 5.10.1, MIT licence (`mqtt-LICENSE.md`).

Never reorder or remove levels in `BANK`: saved scores point at level numbers.
