FROM node:18-alpine

WORKDIR /app

# Install dependencies first for better layer caching
COPY package*.json ./
RUN npm install --omit=dev

# Copy application source
COPY . .

# Default command (overridden per-service in docker-compose.yml)
CMD ["node", "src/api/server.js"]
