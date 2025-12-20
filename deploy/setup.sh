#!/bin/bash
set -e

echo "=== Point Hedge Sniper - Server Setup ==="

INSTALL_DIR="/opt/pointhedge"
SERVICE_USER="ubuntu"

if [ "$EUID" -ne 0 ]; then
  echo "Run as root: sudo bash setup.sh"
  exit 1
fi

echo "[1/6] Installing system packages..."
apt update && apt install -y python3.11 python3.11-venv python3-pip postgresql postgresql-contrib

echo "[2/6] Creating directory..."
mkdir -p $INSTALL_DIR
chown $SERVICE_USER:$SERVICE_USER $INSTALL_DIR

echo "[3/6] Copying files..."
cp -r ../*.py ../modules ../data ../settings.yaml ../requirements.txt $INSTALL_DIR/
cp ../.env $INSTALL_DIR/.env 2>/dev/null || echo "WARNING: Copy .env.example to .env and fill in your data!"

echo "[4/6] Creating virtual environment..."
cd $INSTALL_DIR
python3.11 -m venv venv
source venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt

echo "[5/6] Setting up PostgreSQL..."
sudo -u postgres psql -c "CREATE USER pointhedge WITH PASSWORD 'changeme';" 2>/dev/null || true
sudo -u postgres psql -c "CREATE DATABASE pointhedge OWNER pointhedge;" 2>/dev/null || true
echo "DATABASE_URL=postgresql://pointhedge:changeme@localhost:5432/pointhedge"

echo "[6/6] Installing systemd service..."
cp deploy/pointhedge.service /etc/systemd/system/
systemctl daemon-reload
systemctl enable pointhedge

echo ""
echo "=== Setup Complete ==="
echo ""
echo "Next steps:"
echo "1. Edit /opt/pointhedge/.env with your API keys"
echo "2. Start: sudo systemctl start pointhedge"
echo "3. Logs:  sudo journalctl -u pointhedge -f"
echo ""
