# Polarisx

Polarisx is a Raft-inspired consensus and replication simulator built in plain JavaScript.

## Run

Open `index.html` in a browser.

## Features

- Leader election with follower/candidate/leader states
- Heartbeat and append-entry messaging model
- Majority acknowledgment commit behavior
- Adjustable latency, packet drop rate, and command cadence
- Leader partition injection to observe failover behavior
- Event log for election and commit lifecycle

## Files

- `index.html` - structure and controls
- `style.css` - UI styling
- `app.js` - consensus engine and visualization logic
