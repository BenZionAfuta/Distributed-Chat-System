# Distributed Chat System

Final project for the Distributed Systems course.

## Project Description

The project implements a distributed chat system using Python, TCP sockets and Apache ZooKeeper.

The system contains three chat servers:

- Server 1: localhost:5001
- Server 2: localhost:5002
- Server 3: localhost:5003
- ZooKeeper: localhost:2181

## Main Features

- Multiple chat servers
- Clients can connect to any active server
- Leader election using ZooKeeper
- Ephemeral Sequential election nodes
- Automatic leader replacement after failure
- Global message ordering
- Message replication between servers
- Real-time message delivery to all connected clients
- Active server membership management
- State synchronization when a server joins or recovers

## Requirements

- Python 3
- Docker Desktop
- Apache ZooKeeper Docker container
- Kazoo Python library

## Installation

Create a virtual environment:

```powershell
py -m venv venv