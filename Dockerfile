# Dockerfile
# Baza Node.js LTS
FROM node:20-alpine

# Setează directorul de lucru
WORKDIR /app
    
# Copiază package.json și package-lock.json
COPY package*.json ./

# Instalează dependințele
RUN npm install

# Copiază restul codului aplicației
COPY . .

# Expune portul (doar pentru Consumator/Serverul WebSocket)
EXPOSE 3000