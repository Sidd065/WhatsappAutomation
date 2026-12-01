# GCP deployment: two numbers behind the SQY VPN

Two WhatsApp numbers on one VM, one `waserver` container each. All of the
VM's internet traffic leaves through the SQY office VPN, so WhatsApp only ever
sees an SQY office IP, never a GCP datacenter IP.

| | |
|---|---|
| VM | `vm-whatsapp-dev-01`: project `sy-ai-caller-nonprod`, zone `asia-south1-a`, n2d-standard-2, Ubuntu 24.04, 30 GB |
| IPs | external `34.93.105.169` (reserved `vm-whatsapp-dev-01-ip`), internal `10.110.0.18` (`vm-whatsapp-dev-01-internal-ip`) |
| Firewall | network tag `ssh-admin` only: SSH from the office IPs. Nothing is open on 8081/8082 yet. |
| SSH | `sqyai-admin@34.93.105.169` with the project-wide key, from the office network or the SQY VPN |
| App | `~/WhatsappAutomation` (user `sqyai-admin`) |

## Numbers

`docker-compose.gcp.yml` runs one container per number from the same image:

| Service | Host port | Session and data | API key in `.env` |
|---|---|---|---|
| `wa1` | 8081 | `data/wa1` | `WA1_API_KEY` |
| `wa2` | 8082 | `data/wa2` | `WA2_API_KEY` |

`.env` (gitignored, mode 0600) selects the compose file and holds the keys:

```bash
COMPOSE_FILE=docker-compose.gcp.yml
COMPOSE_PROJECT_NAME=whatsapp
WA_UID=1002                 # id -u of the user that owns data/
WA_GID=1003                 # id -g
WA1_API_KEY=...             # openssl rand -hex 24
WA2_API_KEY=...
```

Route each subdomain to its port (reverse proxy, load balancer or a
Cloudflare origin rule) and add a GCP firewall rule for whatever does the
routing. Replies to inbound connections leave via the GCP NIC (see below), so
any of these work with the VPN on.

To link a phone (once per number), tunnel the ports and open the pair page:

```bash
ssh -L 8081:localhost:8081 -L 8082:localhost:8082 vm-whatsapp-dev-01
# keys: grep API_KEY ~/WhatsappAutomation/.env   (on the VM)
# http://localhost:8081/pair?key=<WA1_API_KEY>   number 1
# http://localhost:8082/pair?key=<WA2_API_KEY>   number 2
```

## Rolling out a new version

The VM has no GitHub credentials: everyone with a project-wide SSH key has sudo
there. Push a git bundle to it from a machine that has the repo instead:

```bash
git bundle create /tmp/wa.bundle main
scp /tmp/wa.bundle vm-whatsapp-dev-01:/tmp/wa.bundle
ssh vm-whatsapp-dev-01 'cd ~/WhatsappAutomation && git pull --ff-only /tmp/wa.bundle main && docker compose up -d --build && rm /tmp/wa.bundle'
```

Builds download Go modules and images through the VPN.

## Network: SQY VPN full tunnel and kill switch

- **Full tunnel.** `openvpn-client@sqy` connects to the Sophos SSL VPN with
  the owner's SQY VPN credentials and accepts the server's
  `redirect-gateway def1`: `0.0.0.0/1` and `128.0.0.0/1` go via `tun0`. GCP
  metadata and DNS (`169.254.169.254`) and private ranges stay on `ens4`.
  Egress is `14.195.70.58` or `203.101.82.42`; Sophos picks one per VPN session.
- **Kill switch.** `sqy-netguard.service` runs before networking, OpenVPN and
  Docker. Nothing may leave `ens4` except the tunnel itself (UDP 8443 to the
  Sophos endpoints), metadata/DNS/DHCP, private ranges, and replies on
  connections that arrived on `ens4`. If the VPN drops, internet traffic from
  the host and from containers is rejected instead of leaving with the GCP IP.
  `docker.service` requires it, so containers never run without it.
- **Inbound.** Connections that arrive on `ens4` (SSH, published ports, load
  balancer health checks) get connmark `0x1`; policy routing (table 100) sends
  their replies back out `ens4` instead of into the tunnel.
- **Reverse-path filter** is loose (`rp_filter=2`); GCE's strict default drops
  legitimate packets once the main table points at `tun0`.

Operations on the VM:

```bash
sqy-vpn status            # tunnel, kill switch, routing, egress IP, containers
sqy-vpn test-killswitch   # stops the VPN briefly and proves nothing leaks
sqy-vpn restart
sqy-vpn logs 100
```

If the owner's SQY VPN password changes, update
`/etc/openvpn/client/sqy.auth` (line 1 username, line 2 password) and run
`sudo systemctl restart openvpn-client@sqy`. Until then the VM has no
internet, by design.

### Files in `host/`

| File | Installed at |
|---|---|
| `sqy.conf.head` | `/etc/openvpn/client/sqy.conf` (followed by the `<ca>`, `<cert>` and `<key>` blocks from the SQY VPN profile; root, 0600) |
| `sqy-netguard` | `/usr/local/sbin/sqy-netguard` (0755) |
| `sqy-netguard.service` | `/etc/systemd/system/sqy-netguard.service` |
| `openvpn-client@sqy.override.conf` | `/etc/systemd/system/openvpn-client@sqy.service.d/override.conf` |
| `docker.sqy-netguard.conf` | `/etc/systemd/system/docker.service.d/sqy-netguard.conf` |
| `sysctl-99-sqy-vpn.conf` | `/etc/sysctl.d/99-sqy-vpn.conf` |
| `networkd-99-sqy-vpn.conf` | `/etc/systemd/networkd.conf.d/99-sqy-vpn.conf` |
| `60-sqy-vpn-policy-routing.yaml` | `/etc/netplan/60-sqy-vpn-policy-routing.yaml` (0600; holds this VM's internal IP and gateway) |
| `sqy-vpn` | `/usr/local/bin/sqy-vpn` (0755) |

The credentials file `/etc/openvpn/client/sqy.auth` and the certificate blocks
are not in the repo.

## Setting up another VM

1. Create it like `vm-whatsapp-dev-01` (n2d: the region has no E2 quota),
   reserve an external IP, and tag it `ssh-admin`.
2. `sudo apt-get install -y openvpn docker.io docker-compose-v2 docker-buildx jq conntrack`
   and `sudo usermod -aG docker $USER`.
3. Get the repo onto it (bundle, as above), create `.env` and
   `data/wa1`, `data/wa2` (mode 0700), and run `docker compose build` while
   the VM still has direct internet.
4. Write `/etc/openvpn/client/sqy.conf` as `host/sqy.conf.head` plus the
   certificate blocks of the SQY VPN profile, and `sqy.auth`. Both root, 0600.
5. Install the `host/` files as listed. In the netplan file, set the new VM's
   internal IP and gateway. Then:

   ```bash
   sudo systemctl daemon-reload && sudo sysctl --system
   sudo netplan generate && sudo systemctl restart systemd-networkd
   sudo systemctl enable --now sqy-netguard openvpn-client@sqy
   sqy-vpn status && sqy-vpn test-killswitch
   ```

6. `docker compose up -d`, then link the phones.
7. On the desktop, run `sqy-vpn add-route <external IP> <name>`, and add an SSH
   alias on the desktop and the laptop.
