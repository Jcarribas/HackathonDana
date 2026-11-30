# Demo de resiliencia: alta de campo-2, caída y recuperación de campo-1

Todo en una máquina, PowerShell, desde la raíz de `eunomia-deployment`. Probado el 30 nov con agentes reales.

## Antes de subir al escenario (T-15 min)

```powershell
.\eunomia.cmd ls                                   # todos "running (healthy)"; si no: .\eunomia.cmd up ; .\eunomia.cmd dana up
# Para enseñar el alta de campo-2 desde cero (borra SOLO campo-2: su agente, wallet, BD e identidad):
.\eunomia.cmd rm campo-2 -y
.\eunomia.cmd dana scenario --reset
```

Terminal A (mapa del CECOPI, déjalo abierto toda la demo):

```powershell
.\eunomia.cmd dana events --consumer cecopi --from aemet --from sos112 --from ume --from voluntarios --from campo-1
# -> http://127.0.0.1:1290/
```

Terminal B: `.\eunomia.cmd dana nodes -w` (estado de cada nodo, se refresca cada 2 s).

**Arranca `events` con todos sus `--from` arriba**: si un proveedor está caído al lanzarlo, el comando aborta.

## En directo

| # | Paso | Comando | Qué enseñar |
|---|---|---|---|
| 1 | Sistema funcionando | (terminal A ya abierta) | Mapa moviéndose, ev/s; terminal B todo `OK` |
| 2 | Alta de campo-2 | `.\eunomia.cmd dana join campo-2` | "NODO campo-2 UNIDO Y PUBLICANDO EN ~35 s"; el mapa A **no se corta** |
| 3 | UME recibe campo-2 | Terminal C: `$env:EUNOMIA_SINK_PORT=1291; .\eunomia.cmd dana events --consumer ume --from campo-2 --from campo-1` | 8 estados → FINALIZED; `← [CAMPO] NODO-CAMPO-2 Catarroja…`; mapa de UME en http://127.0.0.1:1291/ |
| 4 | Cae campo-1 | `.\eunomia.cmd stop campo-1` | Solo se paran `eunomia-campo-1*`; en ~6 s el 📡 NODO-CAMPO-1 se pone gris "SIN SEÑAL"; B: `campo-1 exited … CAÍDO` |
| 5 | El resto sigue | (mirar) | A y C siguen recibiendo aemet/112/UME/voluntarios/campo-2; B todo lo demás `OK` |
| 6 | Recupera campo-1 | `.\eunomia.cmd up campo-1` | ~25 s hasta healthy |
| 7 | Vuelve a enviar | (mirar) | Toast "📡 NODO-CAMPO-1 RESTABLECIDO"; B: `campo-1 running … OK`; **sin renegociar** |

Al terminar: Ctrl+C en A y C (cierran las transferencias; el backend poda las suscripciones solo).

## Tiempos medidos (30 nov)

- `dana join campo-2`: 33-34 s (agente + wallet + alta + credenciales + catálogo).
- UME negocia y abre el push de campo-2: 1,9-6,5 s.
- `eunomia stop campo-1`: 9-10 s; el último dato de campo-1 llega ~4 s después de lanzarlo.
- `eunomia up campo-1`: 22-29 s hasta healthy; los datos vuelven a los ~18-20 s.

## Si algo falla

- El mapa no recibe nada → `.\eunomia.cmd dana nodes`; si no hay suscripciones, relanza la terminal A.
- Un nodo sale `CAÍDO` con 403 → era una transferencia ya cerrada; el backend la poda en 5 eventos.
- Tras reiniciar el backend (`dana down/up` o `docker restart dana-backend-1`) se pierden las suscripciones: relanza los `events`.
