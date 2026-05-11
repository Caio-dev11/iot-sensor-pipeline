# Passo 1: imagem base — Linux leve com Python 3.11 já instalado
FROM python:3.11-slim

# Passo 2: define a pasta de trabalho dentro do container
# É como fazer "cd /app" — todos os comandos seguintes rodam aqui
WORKDIR /app

# Passo 3: copia primeiro só o requirements.txt
# Por quê separado? Docker tem cache por camada — se o código mudar
# mas as dependências não, ele não reinstala tudo do zero
COPY requirements.txt .

# Passo 4: instala as dependências Python
RUN pip install --no-cache-dir -r requirements.txt

# Passo 5: agora copia o restante do código
COPY . .

# Passo 6: comando que roda quando o container iniciar
CMD ["python", "main.py"]