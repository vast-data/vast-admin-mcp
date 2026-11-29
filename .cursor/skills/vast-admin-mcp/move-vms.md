# Move VMS to another cnode

**Author:** Neil Moore
**Version:** v1.0
**Last updated:** 2026-11-29

Cluster `ww-cai-vast-cluster-1`. The management VIP is `198.18.192.220` (`https://vast.dcloud.run`). SSH to the VIP lands on the cnode that holds it.

The OS login is `vastdata`. There is no env var for it. The install password is `vastdata`.
The vCLI admin user is `VAST_VMS_USER`. The password is `VAST_VMS_PASSWORD` in `~/git/.env`.

Vendor page: https://docs.vastdata.com/docs/how-to-move-vms-to-a-different-cnode

This lab moves VMS with `vms modify --preferred-cnode-ids`. It does not deactivate a cnode and it does not create a VIP pool.

## See where VMS is

```bash
ssh vastdata@198.18.192.220
clush -g cnodes 'docker ps --format "{{.Names}}" | grep -x vast_vms'
sudo docker exec -it vast_vms vcli
```

In vcli:

```text
vms list
cnode list
```

The Mgmt-CNode column is the cnode that runs VMS. On 2026-11-29 that was `cnode-128-3-4200`, id 10, `Rack-DB3-U3-DN1`, management address `198.18.192.223`.

## If HTTPS hangs

```bash
sudo docker exec vast_vms ss -lx | grep vms.sock
```

A Recv-Q near 100 on `/tmp/vms.sock` means the API is stuck. nginx accepts the TCP connection and then stalls. That was the state on 2026-11-24 and again on 2026-11-29.

Bring the API back on the same cnode:

```bash
sudo docker exec vast_vms vman restart
```

Do not run `docker restart vast_vms`. Do not pass extra flags. `vman restart` performs its own database cleanup. NFS on `198.18.200.31` port 2049 and S3 on `198.18.200.31` port 443 stay open. The GUI and the CSI API drop until vman finishes.

## Move VMS

After `vms list` returns, still in vcli:

```text
vms modify --preferred-cnode-ids <id>
```

The same command from the shell, with the password still in the environment:

```bash
sudo docker exec -i vast_vms vcli -u "$VAST_VMS_USER" -p "$VAST_VMS_PASSWORD" -c 'vms modify --preferred-cnode-ids <id>'
```

Wait a few minutes. Run `vms list` again. Mgmt-CNode should be the cnode you named. SSH to that cnode's management address and confirm `vast_vms` is running there, and that `clush` shows it on only one cnode.

On 2026-11-29 the target was id 11, `cnode-128-1-4200`, `Rack-DB1-U1-DN1`, `198.18.192.221`:

```text
vms modify --preferred-cnode-ids 11
```

That move finished the same day. Mgmt-CNode is `cnode-128-1-4200`. The VIP `198.18.192.220` is on `Rack-DB1-U1-DN1` with `198.18.192.221`.

## Cnode ids on 2026-11-29

Re-check with `cnode list`. The id is not the rack number.

| id | name | hostname | management |
|----|------|----------|------------|
| 1 | cnode-128-9-4200 | Rack-DB9-U9-DN1 | 198.18.192.229 |
| 2 | cnode-128-11-4200 | Rack-DB11-U11-DN1 | 198.18.192.231 |
| 3 | cnode-128-10-4200 | Rack-DB10-U10-DN1 | 198.18.192.230 |
| 4 | cnode-128-6-4200 | Rack-DB6-U6-DN1 | 198.18.192.226 |
| 5 | cnode-128-4-4200 | Rack-DB4-U4-DN1 | 198.18.192.224 |
| 6 | cnode-128-7-4200 | Rack-DB7-U7-DN1 | 198.18.192.227 |
| 7 | cnode-128-8-4200 | Rack-DB8-U8-DN1 | 198.18.192.228 |
| 8 | cnode-128-2-4200 | Rack-DB2-U2-DN1 | 198.18.192.222 |
| 9 | cnode-128-5-4200 | Rack-DB5-U5-DN1 | 198.18.192.225 |
| 10 | cnode-128-3-4200 | Rack-DB3-U3-DN1 | 198.18.192.223 |
| 11 | cnode-128-1-4200 | Rack-DB1-U1-DN1 | 198.18.192.221 |
