# Setup

Start with the [quick start](../README.md#quick-start). This page is for what comes after it.

## Check a host

```sh
docker exec orbd-agent orbd doctor
```

- An agent needs x86_64 Linux with `/dev/kvm`, or an [Apple Silicon Mac](macos.md). The coordinator
  also runs on arm64 Linux.
- An agent keeps 4 GiB of the host's memory free, or 10% if that is more. So an 8 GB host has no room
  for a 4 GiB orb.

## Add an orb type

Add a line to `orb_types` in `orbd.yaml`, and the same name in Amp. Then run `docker restart orbd`.
All fields are in [`orbd.example.yaml`](../orbd.example.yaml).

An orb keeps its type. To change it, [swap the orb](operations.md#change-an-orbs-type).

## Add a host

Give the coordinator an address that the other host can reach, in `orbd.yaml`:

```yaml
extra_urls: [https://192.0.2.10:7443]    # the first host's address
```

Restart it, and make a token for the new host:

```sh
docker restart orbd
docker exec orbd orbd join-token host-2 --url https://192.0.2.10:7443
```

On the new host, run the agent as in the quick start, with this token and without `--network orbd`.
Then `docker exec orbd orbd agent list` shows both.

Give each host a name of its own. After you remove a host, its name cannot be used again.

## Allow `/dev/kvm`

Set `kvm: true` on an orb type. Start the agents that may run it with `-e ORBD_NESTED_KVM=true`.

This [opens more of the host's kernel](security.md#keep-host-kernels-current) to orbs. These orbs stay
on their host: they cannot be moved or backed up.

## Steer orbs with pools

New orbs go to the host with the most room.

- **Overflow:** a host with `-e ORBD_OVERFLOW=true` gets new orbs only when no other has room. Use it for
  a laptop.
- **Pool:** an orb type with `pool: spot` goes only to hosts with `-e ORBD_POOL=spot`. The name is yours
  to choose. Hosts and types without one are in the pool `default`.

Restart the hosts with their pool first, then change `orb_types`. Orbs that exist stay where they are.

## Put orb disks on XFS

New orbs then share space with the image and start faster. On ext4, each is a full copy.

- Mount an XFS disk, and start the agent with `-v /srv/orbd:/var/lib/orbd` instead of the volume.
- On btrfs, use a subvolume. Run `chattr +C` on it while it is empty. Never defragment or snapshot it.
- Turn on `fstrim.timer`, and `allow-discards` on LUKS. Otherwise freed space does not reach the drive.

## Survive a reboot

When the host shuts down, Docker gives containers 90 seconds. Orbs that are not saved by then lose their
programs. Allow more:

```ini
# /etc/systemd/system/docker.service.d/orbd.conf
[Service]
TimeoutStopSec=360
```

Then run `systemctl daemon-reload`.

## Collect metrics

Set `metrics_listen` in `orbd.yaml`, and `ORBD_METRICS_LISTEN=0.0.0.0:9465` for an agent. Both serve
Prometheus metrics at `/metrics`, **without a password**. So publish the port only where your Prometheus
reaches it, e.g. `-p 127.0.0.1:9465:9465`.

For an alert, run `orbd status --check`. If something is wrong, it exits with 6.

## Stop idle hosts

If your hosts cost money while they run, let the coordinator start and stop them. Put it on a small
machine that is always on, and set `wake:` in [`orbd.example.yaml`](../orbd.example.yaml).

## Run without Docker

Run the [release's binary](https://github.com/samcm/orbd/releases) as root. Copy `/usr/share/orbd` from
the container image: it has the orbs' kernel. `orbd doctor` says what else is missing. Give the systemd
unit:

```ini
[Service]
ExecStart=/usr/local/bin/orbd agent
KillMode=process
TimeoutStopSec=300
ReadWritePaths=/var/lib/orbd /run/netns
DeviceAllow=/dev/kvm rw
DeviceAllow=/dev/net/tun rw
CapabilityBoundingSet=CAP_SYS_ADMIN CAP_NET_ADMIN CAP_SETUID CAP_SETGID CAP_CHOWN CAP_FOWNER CAP_DAC_OVERRIDE CAP_KILL
```

Without `KillMode=process`, a crash of the agent ends its orbs.

The host's firewall now sees the orbs' traffic. If orbs have no internet, `orbd doctor` prints the rule
to add. The same goes for a container with `--network host`.

To build orbd, run `cargo build --release -p orbd`.
