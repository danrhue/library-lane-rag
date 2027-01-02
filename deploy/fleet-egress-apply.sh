#!/bin/bash
# Apply (or flush, if the kill-switch file exists) the fleet agent egress
# guard. Pair with a oneshot systemd unit (WantedBy=multi-user.target) so the
# ruleset is re-applied at every boot.
#
# Kill-switch: create the file below and re-run (or reboot) to disable.
EGRESS_DISABLE_FILE="${EGRESS_DISABLE_FILE:-/etc/fleet/EGRESS_DISABLE}"
NFT_FILE="${NFT_FILE:-/etc/fleet/fleet-egress-agent.nft}"

if [ -f "$EGRESS_DISABLE_FILE" ]; then
    /usr/sbin/nft flush table inet fleet_agent_egress 2>/dev/null
    echo "fleet-egress: DISABLED (kill-switch present), table flushed"
    exit 0
fi
/usr/sbin/nft -f "$NFT_FILE" && echo "fleet-egress: APPLIED"