# Paper Trading — Homework 1 (DSBD 2026/2027)

Applicazione a microservizi che simula una piattaforma per la compravendita di titoli finanziari a prezzi di mercato reali 

## Avvio dell'applicazione

1. Creare il file `.env` nella root del progetto (accanto a `compose.yaml`) con la password dei database:
    POSTGRES_PASSWORD=papertrading

2. Avviare tutti i servizi e i database con Docker Compose:
    docker compose up --build

3. Interfacce Swagger UI disponibili nel browser:
   * `users`: http://localhost:8001/docs
   * `market-data`: http://localhost:8002/docs
   * `portfolio`: http://localhost:8003/docs
   * `orders`: http://localhost:8004/docs

4. Per arrestare i container (`-v` per rimuovere anche i volumi dei database):
    docker compose down

## Principali Endpoint API

### Servizio -> Endpoint -> Descrizione 
- **users** (`:8001`) -> `POST /users` -> registra un utente
- **users** (`:8001`) -> `GET /users/{email}` -> verifica l'esistenza di un utente e lo restituisce
- **users** (`:8001`) -> `DELETE /users/{email}` -> elimina un utente
- **market-data** (`:8002`) -> `POST /watchlist` -> aggiunge un ticker alla watchlist e scarica lo storico degli ultimi 30gg
- **market-data** (`:8002`) -> `GET /watchlist/{email}` -> restituisce la watchlist dell'utente
- **market-data** (`:8002`) -> `DELETE /watchlist/{email}/{ticker}` -> rimuove un ticker dalla watchlist
- **market-data** (`:8002`) -> `GET /prices/{ticker}?days=5` -> restituisce l'ultima chiusura, la data e la media degli ultimi `days` giorni
- **market-data** (`:8002`) -> `POST /prices/{ticker}/refresh` -> aggiorna manualmente i prezzi da Yahoo Finance
- **portfolio** (`:8003`) -> `POST /portfolios` -> apre un portafoglio con 10.000 USD iniziali
- **portfolio** (`:8003`) -> `GET /portfolios/{email}` -> restituisce saldo (`cash`) e posizioni
- **portfolio** (`:8003`) -> `DELETE /portfolios/{email}` -> elimina un portafoglio
- **orders** (`:8004`) -> `POST /orders` -> esegue o rifiuta un ordine (`BUY` / `SELL`)
- **orders** (`:8004`) -> `GET /orders/{email}` -> restituisce lo storico ordini dell'utente
- **orders** (`:8004`) -> `GET /orders/detail/{order_id}` -> restituisce il dettaglio di un ordine

### Esempio rapido di test
1. Registra un utente
2. Apri il portafoglio
3. Aggiungi un titolo alla watchlist
4. Invia un ordine di acquisto
5. Verifica se il portafoglio è aggiornato
