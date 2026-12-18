# Servidor de salas de xadrez (WebSocket) para Render.com - plano gratis
# Anti-cheat: o servidor guarda o estado da partida (python-chess) e so
# aceita lance legal, no turno certo, do jogador certo. Cliente nunca
# manda posicao, so o lance; o servidor confirma e repassa com o FEN.
# Protocolo JSON:
# {"tipo":"criar","nome":"Lucas","genero":"F"}
#   -> {"tipo":"sala","codigo":"...","cor":"brancas"|"pretas","pronta":false,...}
#      (a cor do criador e SORTEADA pelo servidor; quem entra pega a outra)
# {"tipo":"entrar","codigo":"...","nome":"Ana","genero":"M"}
#   -> {"tipo":"sala",...,"cor":...,"pronta":true,"oponente":{nome,genero},
#       "nome_brancas":..,"nome_pretas":..,"genero_brancas":..,"genero_pretas":..}
#      e o criador recebe {"tipo":"oponente_entrou", ...mesmo info...}
# Genero/comandante: o comandante e sempre o REI do python-chess
# (e1/e8, anda 1, xeque/mate/roque padrao) e a dama anda como dama
# (d1/d8) — o genero de cada lado so troca o sprite no cliente
# (feminino: Imperatriz com sprite de dama comanda, Imperador com
# sprite de rei anda como dama). Por isso a validacao de lances e
# xadrez padrao e o SAN/PGN continua valido (K/Q pela funcao).
# Cliente antigo (sem nome/genero no criar/entrar): comportamento
# antigo preservado — criador brancas, quem entra pretas.
# {"tipo":"lance","de":[c,l],"para":[c,l],"promocao":"dama"}
#   -> {"tipo":"lance_confirmado","de":..,"para":..,"fen":"..","resultado":""}
#   ou {"tipo":"erro","mensagem":"Lance ilegal"}
# Coordenadas do cliente: col 0-7 (a-h), lin 0-7 (0 = fileira 8, pretas).
#
# Economia (carteira/skins, ver ECONOMIA.md): recompensa por partida
# concluida creditada SO pelo servidor no Firestore (carteiras/{uid} +
# transacoes/{tx} create-only, idempotente por partida) e compra de
# skin na loja (catalogo dinamico em GET /loja-catalogo.json;
# {"tipo":"comprar_skin","token":..,"skin_id":..} ->
# {"tipo":"compra",...}): o servidor valida token/saldo pelo catalogo
# DELE (preco do cliente nunca e aceito), debita gratis primeiro
# (1 paga = 10 gratis) e concede a skin no inventario na MESMA
# transacao Firestore, idempotente por uid+skin (repetir = ja_possui,
# sem cobrar de novo). Sem service account responde
# backend_nao_configurado e NAO cobra nem concede nada. O cliente se
# autentica com o ID token do Firebase ({"tipo":"autenticar","token":..}
# ou campo "token" no criar/entrar/recompensa_bot); o token e validado
# contra as chaves publicas do Google, sem segredo. Escrever no
# Firestore exige a service account do Render (nunca no repo/chat):
# variavel FIREBASE_SERVICE_ACCOUNT_JSON se existir, senao o Secret
# File /etc/secrets/firebase-service-account.json; sem ela o
# servidor valida e calcula, mas responde creditado=false
# (motivo backend_nao_configurado) e o cliente usa o saldo local
# nao-verificado. Online o servidor valida os lances (recompensa
# confiavel); bot e relato do cliente, limitado por teto diario,
# cooldown e partida minima — o teto e o limite do estrago.
#
# Ranqueada (ver ECONOMIA.md, secao Ranqueada): SO conta Google
# (claim firebase.sign_in_provider == "google.com" do ID token;
# convidado/anonimo recebe ranqueada_erro com mensagem clara).
# {"tipo":"ranqueada_entrar","token":..,"nome":..,"genero":..}
#   -> {"tipo":"ranqueada_fila","posicao":1,"esperando":true}
#      ou pareado na hora / {"tipo":"ranqueada_erro","motivo":..,
#      "mensagem":..} (sem_login|convidado|ja_na_fila|ja_em_partida)
# {"tipo":"ranqueada_sair"} -> {"tipo":"ranqueada_saiu","ok":bool}
# Pareamento FIFO simples (sem faixa de patente na v1): os dois
# recebem {"tipo":"ranqueada_pareado","codigo":..,"cor":..,
# "pronta":true,"fen":..,"partida_id":..,"oponente":{nome,genero},
# "nome_brancas":..,...} — cor sorteada; dai em diante e o MESMO
# fluxo de lance da sala comum. No fim (mate/empate/abandono) cada
# um recebe {"tipo":"resultado_ranqueada", detalhamento completo:
# base, bonus_capturas (+lista), ajuste, total, patente_antes/
# depois, pontos_totais, creditado/motivo}. Pontos/patente so o
# servidor escreve (ranqueada/{uid} + transacoes/{tx} idempotente);
# cliente nunca escreve ponto/patente. Abandono (desconectar com a
# partida comecada) = derrota de quem saiu, vitoria de quem ficou,
# pontos calculados das capturas ate ali (partida curta rende
# pouco por construcao: base tem piso, bonus zero sem captura).
#
# Migracao de conta local (convidado criado offline/sem servico de
# contas, so neste aparelho): {"tipo":"migrar_local","token":..,
# "gratis":N,"xp":N} -> {"tipo":"migracao",...}. O cliente primeiro
# registra de verdade no Firebase (anonimo, mesmo nome/genero, via
# ponte JS) e so entao pede a migracao com o ID token. Saldo local
# e relato do cliente (editavel!), por isso: teto duro (gratis/xp),
# paga NUNCA migra (local nunca ganhou paga de verdade), uma vez
# so por uid (transacao deterministica) e so pra carteira nova/
# zerada — carteira com saldo nao e sobrescrita nem somada.
import asyncio, base64, hashlib, json, mimetypes, os, re, secrets, signal
import threading, time, urllib.error, urllib.parse, urllib.request
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import unquote, urlsplit
import chess
import websockets
from websockets.datastructures import Headers
from websockets.http11 import Response

# Export web do Godot servido no mesmo servico: GET / -> web/index.html,
# GET /index.wasm etc. -> arquivos da pasta web/ ao lado deste arquivo.
# Upgrade WebSocket continua caindo no handler de salas (tratar).
PASTA_WEB = Path(__file__).resolve().parent / "web"
TIPOS_EXTRA = {".wasm": "application/wasm", ".pck": "application/octet-stream",
               ".js": "text/javascript", ".html": "text/html; charset=utf-8",
               ".webmanifest": "application/manifest+json",
               ".json": "application/json"}

def _resposta_http(status, corpo, tipo="text/plain; charset=utf-8", gzip_enc=False):
    if isinstance(corpo, str):
        corpo = corpo.encode()
    hs = [("Content-Type", tipo),
          ("Content-Length", str(len(corpo))),
          ("Cache-Control", "no-cache")]
    if gzip_enc:
        hs.append(("Content-Encoding", "gzip"))
    return Response(status, "OK" if status == 200 else "Erro", Headers(hs), corpo)

# Proxy transparente do helper de login do Firebase: o cliente usa
# authDomain=chesslands.onrender.com (mesma origem do jogo) e
# GET /__/auth/* (+ /__/firebase/init.json) e buscado no
# firebaseapp.com e servido como se fosse daqui. Sem isso o
# signInWithRedirect/linkWithRedirect do mobile volta do Google
# mas o resultado se perde (storage de terceiros particionado no
# Chrome Android: getRedirectResult=null, loop pra tela de login).
# E a "Option 3" oficial do Firebase pra host fora do Hosting.
# Requer tambem https://chesslands.onrender.com/__/auth/handler
# nos Authorized redirect URIs do cliente OAuth web no Google
# Cloud (console, uma vez; manter o do firebaseapp.com junto).
AUTH_HELPER = "https://chess-lands-66a8b.firebaseapp.com"

def _proxy_auth_helper(requisicao):
    destino = AUTH_HELPER + requisicao.path
    pedido = urllib.request.Request(destino, headers={
        "User-Agent": requisicao.headers.get("User-Agent", "ChessLands"),
        "Accept": requisicao.headers.get("Accept", "*/*"),
    })
    try:
        with urllib.request.urlopen(pedido, timeout=10) as resp:
            corpo = resp.read()
            tipo = resp.headers.get("Content-Type",
                                    "text/html; charset=utf-8")
            return _resposta_http(resp.status, corpo, tipo)
    except urllib.error.HTTPError as e:
        return _resposta_http(e.code, e.read() or b"",
                              e.headers.get("Content-Type",
                                            "text/plain; charset=utf-8"))
    except Exception:
        return _resposta_http(502, "ChessLands - login indisponivel")

def processar_http(conexao, requisicao):
    # None = deixa o upgrade WebSocket seguir; Response = responde HTTP puro.
    if "upgrade" in requisicao.headers.get("Connection", "").lower():
        return None
    caminho = unquote(urlsplit(requisicao.path).path)
    if caminho.startswith("/__/auth/") \
            or caminho == "/__/firebase/init.json":
        return _proxy_auth_helper(requisicao)
    if caminho in ("/loja-catalogo", "/loja-catalogo.json"):
        # Catalogo dinamico da loja (publico, sem login): o jogo
        # sincroniza preco/ativo/ordem daqui ao abrir a loja.
        return _resposta_http(200, json.dumps(catalogo_loja()),
                              "application/json")
    if caminho == "/economia-status":
        # Vale pras duas fontes da credencial (variavel ou Secret
        # File) e so diz true com JSON valido — sem expor segredo.
        return _resposta_http(200, json.dumps(
            {"backend_configurado": _service_account() is not None}),
            "application/json")
    if caminho in ("", "/"):
        caminho = "/index.html"
    arquivo = (PASTA_WEB / caminho.lstrip("/")).resolve()
    if PASTA_WEB.resolve() not in arquivo.parents:
        return _resposta_http(404, "ChessLands - nao encontrado")
    # .wasm vai comprimido no repo (limite de upload): serve .gz com
    # Content-Encoding gzip, o navegador descomprime sozinho.
    gz = arquivo.with_name(arquivo.name + ".gz")
    if not arquivo.is_file() and gz.is_file():
        tipo = TIPOS_EXTRA.get(arquivo.suffix.lower()) or "application/octet-stream"
        return _resposta_http(200, gz.read_bytes(), tipo, gzip_enc=True)
    if not arquivo.is_file():
        return _resposta_http(404, "ChessLands - nao encontrado")
    tipo = TIPOS_EXTRA.get(arquivo.suffix.lower()) \
        or mimetypes.guess_type(arquivo.name)[0] or "application/octet-stream"
    return _resposta_http(200, arquivo.read_bytes(), tipo)

MAX_MSG = 4096         # bytes por mensagem (ID token Firebase ~1 KB)
MAX_SALAS = 200
RATE_JANELA = 10.0     # segundos
RATE_MAX = 30          # mensagens por janela, por conexao
PROMOCOES = {"dama": chess.QUEEN, "torre": chess.ROOK,
             "bispo": chess.BISHOP, "cavalo": chess.KNIGHT}

salas = {}  # codigo -> {"jogadores": [ws_brancas|None, ws_pretas|None],
fila_ranqueada = []  # entradas {ws, estado, uid, nome, genero, desde}
conexoes = {}  # ws -> estado {codigo, cor, uid, provedor} (o pareamento
               # da ranqueada escreve no estado do OUTRO jogador, que
               # esta esperando na fila sem mandar mensagem)
            #            "perfis": [{nome,genero}|None, {nome,genero}|None],
            #            "tabuleiro": chess.Board, "iniciou": bool, "encerrada": bool}
            # jogadores[0] e sempre BRANCAS e [1] PRETAS (quem criou pode
            # cair em qualquer um dos dois: a cor e sorteada na criacao).

NOME_RE = re.compile(r"^[A-Za-z0-9_-]{3,8}$")

def perfil_de(dados):
    # Nome/genero vindos do cliente, validados/saneados: nome fora do
    # formato vira generico, genero so "F"/"M". (A unicidade do nome e
    # do registro de contas; aqui e so exibicao na partida.)
    nome = str(dados.get("nome", "")).strip()
    if not NOME_RE.match(nome):
        nome = "Jogador"
    genero = "F" if str(dados.get("genero", "M")).upper() == "F" else "M"
    return {"nome": nome, "genero": genero}

def info_sala(sala, meu_indice):
    # Nomes/generos dos dois lados ("" / "M" enquanto o outro nao entrou).
    perfis = sala["perfis"]
    outro = perfis[1 - meu_indice]
    return {
        "oponente": outro,
        "nome_brancas": perfis[0]["nome"] if perfis[0] else "",
        "nome_pretas": perfis[1]["nome"] if perfis[1] else "",
        "genero_brancas": perfis[0]["genero"] if perfis[0] else "M",
        "genero_pretas": perfis[1]["genero"] if perfis[1] else "M",
    }

def novo_codigo():
    # Codigo nao previsivel: secrets, 8 caracteres.
    alfabeto = "ABCDEFGHJKMNPQRSTUVWXYZ23456789"
    while True:
        codigo = "".join(secrets.choice(alfabeto) for _ in range(8))
        if codigo not in salas:
            return codigo

def para_casa(col, lin):
    return chess.square(col, 7 - lin)

async def enviar(ws, dados):
    try:
        await ws.send(json.dumps(dados))
    except Exception:
        pass

async def tratar(ws):
    # Estado da conexao num dict: a fila ranqueada pareia dois
    # jogadores a partir do handler de UM deles e precisa gravar
    # codigo/cor no outro. As variaveis locais sincronizam com o
    # dict no inicio de cada mensagem e de volta no fim (toda
    # branch que muda estado cai no fim do laco, sem continue).
    estado = {"codigo": None, "cor": None, "uid": None, "provedor": ""}
    conexoes[ws] = estado
    codigo = None
    cor = None  # True = brancas, False = pretas
    uid = None  # conta Firebase autenticada (recompensa), opcional
    tempos = []
    try:
        async for msg in ws:
            codigo, cor, uid = estado["codigo"], estado["cor"], estado["uid"]
            agora = time.monotonic()
            tempos = [t for t in tempos if agora - t < RATE_JANELA]
            if len(tempos) >= RATE_MAX:
                await enviar(ws, {"tipo": "erro", "mensagem": "Muitas mensagens, espera um pouco"})
                continue
            tempos.append(agora)
            if len(msg) > MAX_MSG:
                await enviar(ws, {"tipo": "erro", "mensagem": "Mensagem grande demais"})
                continue
            try:
                dados = json.loads(msg)
            except (ValueError, TypeError):
                await enviar(ws, {"tipo": "erro", "mensagem": "JSON invalido"})
                continue
            if not isinstance(dados, dict):
                continue
            tipo = dados.get("tipo")
            if tipo in ("criar", "entrar") and codigo is not None:
                await enviar(ws, {"tipo": "erro", "mensagem": "Ja estas numa sala"})
            elif tipo in ("criar", "entrar") and any(
                    e["ws"] is ws for e in fila_ranqueada):
                await enviar(ws, {"tipo": "erro",
                    "mensagem": "Sai da fila da ranqueada primeiro"})
            elif tipo == "criar":
                if len(salas) >= MAX_SALAS:
                    await enviar(ws, {"tipo": "erro", "mensagem": "Servidor cheio"})
                    continue
                if dados.get("token"):
                    uid = await asyncio.to_thread(
                        validar_id_token, dados["token"]) or uid
                codigo = novo_codigo()
                # Cor sorteada (cliente novo manda nome/genero; cliente
                # antigo, sem nome, mantem o comportamento antigo:
                # criador de brancas).
                cor = secrets.choice([True, False]) if "nome" in dados else True
                indice = 0 if cor else 1
                jogadores = [None, None]; jogadores[indice] = ws
                perfis = [None, None]; perfis[indice] = perfil_de(dados)
                uids = [None, None]; uids[indice] = uid
                salas[codigo] = {"jogadores": jogadores, "perfis": perfis,
                                 "uids": uids, "ranqueada": False,
                                 "capturas": [[], []],
                                 "partida_id": secrets.token_hex(16),
                                 "recompensada": False,
                                 "tabuleiro": chess.Board(),
                                 "iniciou": False, "encerrada": False}
                await enviar(ws, {"tipo": "sala", "codigo": codigo,
                                  "cor": "brancas" if cor else "pretas",
                                  "pronta": False,
                                  "fen": salas[codigo]["tabuleiro"].fen(),
                                  **info_sala(salas[codigo], indice)})
            elif tipo == "entrar":
                if dados.get("token"):
                    uid = await asyncio.to_thread(
                        validar_id_token, dados["token"]) or uid
                alvo = str(dados.get("codigo", "")).strip().upper()[:8]
                sala = salas.get(alvo)
                # "iniciou" impede um terceiro de ocupar o lugar de quem
                # desconectou no meio da partida. Quem entra ocupa o
                # lugar livre (a cor oposta a do criador).
                livre = None
                if sala and not sala["iniciou"]:
                    for i in (0, 1):
                        if sala["jogadores"][i] is None:
                            livre = i
                if sala and livre is not None:
                    codigo = alvo
                    sala["jogadores"][livre] = ws
                    sala["perfis"][livre] = perfil_de(dados)
                    sala["uids"][livre] = uid
                    sala["iniciou"] = True
                    cor = livre == 0
                    await enviar(ws, {"tipo": "sala", "codigo": codigo,
                                      "cor": "brancas" if cor else "pretas",
                                      "pronta": True,
                                      "fen": sala["tabuleiro"].fen(),
                                      **info_sala(sala, livre)})
                    await enviar(sala["jogadores"][1 - livre],
                                 {"tipo": "oponente_entrou",
                                  **info_sala(sala, 1 - livre)})
                else:
                    await enviar(ws, {"tipo": "erro", "mensagem": "Sala nao encontrada ou cheia"})
            elif tipo == "autenticar":
                identidade = await asyncio.to_thread(
                    validar_identidade, dados.get("token", ""))
                if identidade:
                    uid = identidade["uid"]
                    estado["provedor"] = identidade["provedor"]
                if uid and codigo in salas and cor is not None:
                    salas[codigo]["uids"][0 if cor else 1] = uid
                if uid:  # carteira zerada + pack padrao, se faltarem
                    asyncio.create_task(asyncio.to_thread(garantir_conta, uid))
                await enviar(ws, {"tipo": "autenticado", "ok": bool(uid)})
            elif tipo == "recompensa_bot":
                # Relato do cliente (partida local): exige conta e
                # partida minima; teto/cooldown/idempotencia em
                # creditar(). Convidado local nem chega aqui (sem
                # token, o cliente credita so no saldo local).
                if dados.get("token"):
                    uid = await asyncio.to_thread(
                        validar_id_token, dados["token"]) or uid
                partida_id = str(dados.get("partida_id", ""))
                resultado = str(dados.get("resultado", ""))
                dificuldade = str(dados.get("dificuldade", "medio"))
                lances = dados.get("lances"); duracao = dados.get("duracao_seg")
                if not uid:
                    await enviar(ws, {"tipo": "recompensa", "origem": "bot",
                        "partida_id": partida_id, "creditado": False,
                        "motivo": "sem_login", "gratis_delta": 0,
                        "xp_delta": 0, "carteira": None})
                elif not PARTIDA_ID_RE.match(partida_id) \
                        or resultado not in ("vitoria", "empate", "derrota") \
                        or dificuldade not in ("facil", "medio", "dificil") \
                        or type(lances) is not int or type(duracao) is not int \
                        or lances < BOT_MIN_LANCES \
                        or duracao < BOT_MIN_DURACAO_SEG:
                    await enviar(ws, {"tipo": "recompensa", "origem": "bot",
                        "partida_id": partida_id, "creditado": False,
                        "motivo": "partida_curta", "gratis_delta": 0,
                        "xp_delta": 0, "carteira": None})
                else:
                    await _recompensar(ws, uid, partida_id, "bot",
                                       resultado, dificuldade)
            elif tipo == "migrar_local":
                # Migracao do saldo local nao-verificado (conta que
                # nasceu offline). Token exigido NA mensagem; valores
                # sao relato do cliente, teto/idempotencia em
                # migrar_local(). Paga nao migra nunca.
                identidade = await asyncio.to_thread(
                    validar_identidade, dados.get("token", ""))
                if not identidade:
                    await enviar(ws, {"tipo": "migracao", "ok": False,
                        "motivo": "sem_login", "gratis_delta": 0,
                        "xp_delta": 0, "carteira": None})
                else:
                    uid = identidade["uid"]
                    estado["provedor"] = identidade["provedor"]
                    gratis_local = dados.get("gratis")
                    xp_local = dados.get("xp")
                    if type(gratis_local) is not int \
                            or type(xp_local) is not int:
                        await enviar(ws, {"tipo": "migracao", "ok": False,
                            "motivo": "valores_invalidos",
                            "gratis_delta": 0, "xp_delta": 0,
                            "carteira": None})
                    else:
                        r = await asyncio.to_thread(
                            migrar_local, uid, gratis_local, xp_local)
                        await enviar(ws, {"tipo": "migracao", **r})
            elif tipo == "comprar_skin":
                # Loja: token no pedido ou conta ja autenticada nesta
                # conexao. Preco/saldo/posse decidem no servidor
                # (comprar()); aqui so autentica e repassa o veredito.
                if dados.get("token"):
                    uid = await asyncio.to_thread(
                        validar_id_token, dados["token"]) or uid
                skin_id = str(dados.get("skin_id", ""))[:64]
                moeda = str(dados.get("moeda", ""))[:16]
                if not uid:
                    await enviar(ws, {"tipo": "compra", "skin_id": skin_id,
                        "ok": False, "motivo": "sem_login",
                        "gratis_delta": 0, "paga_delta": 0,
                        "carteira": None})
                else:
                    r = await asyncio.to_thread(comprar, uid, skin_id, moeda)
                    await enviar(ws, {"tipo": "compra",
                                      "skin_id": skin_id, **r})
            elif tipo == "ranqueada_entrar":
                # Token exigido NA mensagem (nao herda identidade
                # anterior da conexao): sem token valido, sem fila.
                identidade = await asyncio.to_thread(
                    validar_identidade, dados.get("token", ""))
                if identidade:
                    uid = identidade["uid"]
                    estado["provedor"] = identidade["provedor"]
                perfil = perfil_de(dados)
                if not identidade:
                    await enviar(ws, {"tipo": "ranqueada_erro",
                        "motivo": "sem_login",
                        "mensagem": "Entra com a tua conta Google pra jogar a ranqueada."})
                elif estado["provedor"] != "google.com":
                    await enviar(ws, {"tipo": "ranqueada_erro",
                        "motivo": "convidado",
                        "mensagem": "A ranqueada é só para contas Google. Convidado não joga ranqueada — entra com Google pra subir de patente."})
                elif codigo is not None:
                    await enviar(ws, {"tipo": "ranqueada_erro",
                        "motivo": "ja_em_partida",
                        "mensagem": "Já estás numa partida."})
                elif any(e["ws"] is ws or e["uid"] == uid
                         for e in fila_ranqueada):
                    await enviar(ws, {"tipo": "ranqueada_erro",
                        "motivo": "ja_na_fila",
                        "mensagem": "Já estás na fila da ranqueada."})
                else:
                    await _abandonar_salas_ranqueadas_do_uid(uid, ws)
                    entrada = {"ws": ws, "estado": estado, "uid": uid,
                               "nome": perfil["nome"],
                               "genero": perfil["genero"],
                               "desde": time.time()}
                    fila_ranqueada.append(entrada)
                    await _tentar_parear_ranqueada()
                    # pareado: o estado ganhou codigo/cor na fila
                    codigo, cor = estado["codigo"], estado["cor"]
                    if entrada in fila_ranqueada:
                        await enviar(ws, {"tipo": "ranqueada_fila",
                            "posicao": fila_ranqueada.index(entrada) + 1,
                            "esperando": True})
            elif tipo == "ranqueada_sair":
                antes = len(fila_ranqueada)
                fila_ranqueada[:] = [e for e in fila_ranqueada
                                     if e["ws"] is not ws]
                await enviar(ws, {"tipo": "ranqueada_saiu",
                                  "ok": len(fila_ranqueada) < antes})
            elif tipo == "lance" and codigo in salas:
                sala = salas[codigo]
                tabuleiro = sala["tabuleiro"]
                if sala["encerrada"]:
                    await enviar(ws, {"tipo": "erro", "mensagem": "Partida encerrada"})
                    continue
                if sala["jogadores"][0] is None or sala["jogadores"][1] is None:
                    await enviar(ws, {"tipo": "erro", "mensagem": "Oponente ainda nao entrou"})
                    continue
                if tabuleiro.turn != (chess.WHITE if cor else chess.BLACK):
                    await enviar(ws, {"tipo": "erro", "mensagem": "Nao e teu turno"})
                    continue
                try:
                    de = _casa_valida(dados["de"]); para = _casa_valida(dados["para"])
                    nome_promocao = str(dados.get("promocao", "dama")).lower()
                    eh_promocao = _eh_promocao(tabuleiro, de, para)
                    if eh_promocao and nome_promocao not in PROMOCOES:
                        await enviar(ws, {"tipo": "erro", "mensagem": "Promocao invalida"})
                        continue
                    lance = chess.Move(para_casa(de[0], de[1]), para_casa(para[0], para[1]),
                                       promotion=PROMOCOES[nome_promocao] if eh_promocao else None)
                except (KeyError, IndexError, TypeError, ValueError):
                    await enviar(ws, {"tipo": "erro", "mensagem": "Lance malformado"})
                    continue
                if lance not in tabuleiro.legal_moves:
                    await enviar(ws, {"tipo": "erro", "mensagem": "Lance ilegal"})
                    continue
                if sala.get("ranqueada"):
                    # Historico de capturas derivado do tabuleiro DO
                    # SERVIDOR (nunca do cliente): alimenta base/bonus.
                    captura = _captura_do_lance(tabuleiro, lance)
                    if captura:
                        sala["capturas"][0 if cor else 1].append(captura)
                tabuleiro.push(lance)
                resultado = ""
                if tabuleiro.is_checkmate():
                    resultado = "mate_brancas" if tabuleiro.turn == chess.BLACK else "mate_pretas"
                elif tabuleiro.is_stalemate() or tabuleiro.is_insufficient_material() \
                        or tabuleiro.can_claim_fifty_moves() \
                        or tabuleiro.can_claim_threefold_repetition():
                    resultado = "empate"
                if resultado:
                    sala["encerrada"] = True
                    if sala.get("ranqueada") and not sala.get("ranqueada_creditada"):
                        sala["ranqueada_creditada"] = True
                        res = ["empate", "empate"] if resultado == "empate" else \
                            (["vitoria", "derrota"] if resultado == "mate_brancas"
                             else ["derrota", "vitoria"])
                        asyncio.create_task(_finalizar_ranqueada(sala, res))
                    if not sala["recompensada"] and \
                            len(tabuleiro.move_stack) >= ONLINE_MIN_LANCES:
                        sala["recompensada"] = True
                        for i in (0, 1):
                            if resultado == "empate":
                                res_i = "empate"
                            elif (resultado == "mate_brancas") == (i == 0):
                                res_i = "vitoria"
                            else:
                                res_i = "derrota"
                            asyncio.create_task(_recompensar(
                                sala["jogadores"][i], sala["uids"][i],
                                sala["partida_id"], "online", res_i))
                confirmacao = {"tipo": "lance_confirmado", "de": de, "para": para,
                               "promocao": nome_promocao if eh_promocao else "",
                               "fen": tabuleiro.fen(), "resultado": resultado}
                for jogador in sala["jogadores"]:
                    if jogador is not None:
                        await enviar(jogador, confirmacao)
            estado.update(codigo=codigo, cor=cor, uid=uid)
    except websockets.ConnectionClosed:
        pass
    finally:
        fila_ranqueada[:] = [e for e in fila_ranqueada if e["ws"] is not ws]
        conexoes.pop(ws, None)
        codigo, cor, uid = estado["codigo"], estado["cor"], estado["uid"]
        if codigo in salas:
            sala = salas[codigo]
            for i, jogador in enumerate(sala["jogadores"]):
                if jogador is ws:
                    sala["jogadores"][i] = None
            if sala.get("ranqueada") and sala["iniciou"] \
                    and not sala["encerrada"] \
                    and not sala.get("ranqueada_creditada"):
                # Abandono na ranqueada = derrota de quem saiu (mesmo
                # cedo: pontos vem das capturas, partida curta rende
                # o piso e nao da pra farmar abandonando conta alt).
                _finalizar_abandono(sala, 0 if cor else 1)
            if sala["iniciou"] and not sala["encerrada"] \
                    and not sala["recompensada"] \
                    and len(sala["tabuleiro"].move_stack) >= ABANDONO_MIN_LANCES:
                sala["recompensada"] = True
                for i, jogador in enumerate(sala["jogadores"]):
                    if jogador is not None:
                        asyncio.create_task(_recompensar(
                            jogador, sala["uids"][i], sala["partida_id"],
                            "online", "vitoria"))
            if sala["iniciou"]:
                sala["encerrada"] = True  # sem reconexao: quem saiu, perdeu a sala
            for jogador in sala["jogadores"]:
                if jogador is not None:
                    await enviar(jogador, {"tipo": "oponente_saiu"})
            if all(j is None for j in sala["jogadores"]):
                del salas[codigo]

def _casa_valida(casa):
    # [col, lin] de inteiros 0-7 (bool e float de JSON nao servem).
    if not isinstance(casa, (list, tuple)) or len(casa) != 2:
        raise ValueError
    col, lin = casa
    if type(col) is not int or type(lin) is not int \
            or not (0 <= col <= 7 and 0 <= lin <= 7):
        raise ValueError
    return [col, lin]

def _eh_promocao(tabuleiro, de, para):
    peca = tabuleiro.piece_at(para_casa(de[0], de[1]))
    return peca is not None and peca.piece_type == chess.PAWN and para[1] in (0, 7)

# ================= Economia: carteira, XP, recompensas =================
# Valores modestos e documentados (ECONOMIA.md). Moeda gratis ♥ e a
# unica ganha jogando; moeda paga ♠ nunca e concedida por partida
# (so compra futura, desligada). Conversao em compras/giros futuros:
# 1 paga = 10 gratis (helper no cliente, conta.gd).
PROJETO_FIREBASE = os.environ.get("FIREBASE_PROJECT_ID", "chess-lands-66a8b")
RECOMPENSAS = {
    # origem: participacao/vitoria/empate em (gratis, xp); derrota =
    # so participacao. Bot: vitoria varia com a dificuldade.
    "online": {"participacao": (10, 20), "vitoria": (15, 30), "empate": (5, 10)},
    "bot": {"participacao": (5, 10), "empate": (3, 5),
            "vitoria": {"facil": (5, 15), "medio": (10, 15), "dificil": (15, 15)}},
}
BOT_TETO_DIA = 10        # recompensas de bot por dia (UTC), por conta
ONLINE_TETO_DIA = 20     # idem online (anti-farm com contas combinadas)
BOT_COOLDOWN_SEG = 120   # minimo entre duas recompensas de bot
BOT_MIN_LANCES = 10      # meios-lances minimos relatados (bot)
BOT_MIN_DURACAO_SEG = 45 # duracao minima relatada (bot)
ONLINE_MIN_LANCES = 10   # meios-lances validados pelo servidor
ABANDONO_MIN_LANCES = 20 # vitoria por abandono so apos isso
PARTIDA_ID_RE = re.compile(r"^[A-Za-z0-9_-]{8,64}$")
PECAS = ["rei", "dama", "torre", "bispo", "cavalo", "peao"]  # pack padrao

# Loja dinamica: catalogo de venda DO SERVIDOR e a fonte da
# verdade (preco, ativo/inativo, ordem, destaque, raridade, pack,
# peca, nome). O jogo so espelha/sincroniza via GET
# /loja-catalogo.json ao abrir a loja (cache local + fallback
# embutido offline) e exibe so skin ATIVA que ja exista na base
# dele (skins.gd); skin desconhecida no cliente e ignorada.
# Skin ja interna mas fora da loja entra/sai/muda de preco SO
# mudando o servidor, sem atualizar o jogo: editar SKINS_VENDA
# abaixo (deploy do servidor) OU o arquivo opcional
# catalogo-loja.json ao lado deste servidor.py — ele e relido
# quando o mtime muda, sem restart. Formato do arquivo:
# {"itens": [{"id": "natal_rei", "ativo": false},
#            {"id": "natal_dama", "preco_gratis": 600,
#             "preco_paga": 60, "ordem": 1, "destaque": true}]}
# Entrada parcial mescla sobre a base pelo id; entrada nova
# precisa dos campos completos. Compra valida por ESTE catalogo
# (preco do cliente nunca e aceito; inativa = fora_da_loja).
# Custo sempre em gratis; paga cobre PAGA_VALE_GRATIS cada e so
# entra depois de esgotar o gratis (plano gratis-primeiro).
PAGA_VALE_GRATIS = 10
# Escala oficial de raridades (crescente): normal < verde <
# azul < roxo < dourado < vermelho. Dourado/vermelho = bem
# raros e caros (evento/sazonal). Natal e EVENTO dourado:
# 50 paga por enquanto (500 gratis pelo equivalente 1:10);
# pode aumentar depois so aqui / catalogo-loja.json, sem
# atualizar o jogo. Aliases legados normalizam na leitura:
# comum=normal, raro=azul, epico=roxo, lendario=dourado,
# mitico=vermelho (inventario antigo nao migra).
RARIDADES = ["normal", "verde", "azul", "roxo", "dourado",
             "vermelho"]
RARIDADE_ALIASES = {"comum": "normal", "common": "normal",
                    "raro": "azul", "rara": "azul", "rare": "azul",
                    "epico": "roxo", "épico": "roxo",
                    "epica": "roxo", "épica": "roxo",
                    "epic": "roxo", "lendario": "dourado",
                    "lendário": "dourado", "lendaria": "dourado",
                    "lendária": "dourado", "legendary": "dourado",
                    "mitico": "vermelho", "mítico": "vermelho",
                    "mitica": "vermelho", "mítica": "vermelho",
                    "mythic": "vermelho"}

def normalizar_raridade(valor):
    texto = str(valor or "").strip().lower()
    if texto in RARIDADES:
        return texto
    return RARIDADE_ALIASES.get(texto)

SKINS_VENDA = {
    "natal_dama": {"nome": "Dama de Natal", "peca": "dama",
                   "raridade": "dourado", "pack": "natal",
                   "preco_gratis": 500, "preco_paga": 50,
                   "ativo": True, "ordem": 1, "destaque": True},
    "natal_rei": {"nome": "Rei de Natal", "peca": "rei",
                  "raridade": "dourado", "pack": "natal",
                  "preco_gratis": 500, "preco_paga": 50,
                  "ativo": True, "ordem": 2, "destaque": True},
}
SKIN_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
ARQUIVO_CATALOGO_LOJA = Path(__file__).resolve().parent / "catalogo-loja.json"
_catalogo_cache = {"mtime": None, "itens": None}

def _inteiro_valido(valor, minimo=0, maximo=100000000):
    return type(valor) is int and minimo <= valor <= maximo

def _validar_item_loja(skin_id, item):
    """Item completo saneado ou None (entrada invalida e ignorada,
    nunca derruba o catalogo nem a compra das outras skins)."""
    if not SKIN_ID_RE.match(str(skin_id)) or not isinstance(item, dict):
        return None
    raridade = normalizar_raridade(item.get("raridade"))
    if item.get("peca") not in PECAS or raridade is None:
        return None
    if not _inteiro_valido(item.get("preco_gratis")) \
            or not _inteiro_valido(item.get("preco_paga")):
        return None
    if int(item["preco_gratis"]) <= 0 and int(item["preco_paga"]) <= 0:
        return None
    ordem = item.get("ordem", 999)
    if not _inteiro_valido(ordem, -100000, 100000):
        ordem = 999
    return {"id": str(skin_id),
            "nome": str(item.get("nome", skin_id))[:60],
            "peca": item["peca"], "raridade": raridade,
            "pack": str(item.get("pack", ""))[:40],
            "preco_gratis": int(item["preco_gratis"]),
            "preco_paga": int(item["preco_paga"]),
            "ativo": item.get("ativo", True) is True,
            "ordem": int(ordem),
            "destaque": item.get("destaque", False) is True}

def _itens_catalogo_loja():
    """{id: item} base + override catalogo-loja.json (relido por
    mtime). Arquivo ausente/quebrado = so a base, sem erro."""
    try:
        mtime = ARQUIVO_CATALOGO_LOJA.stat().st_mtime
    except OSError:
        mtime = None
    if _catalogo_cache["itens"] is not None \
            and _catalogo_cache["mtime"] == mtime:
        return _catalogo_cache["itens"]
    bruto = {sid: dict(item) for sid, item in SKINS_VENDA.items()}
    if mtime is not None:
        try:
            dados = json.loads(
                ARQUIVO_CATALOGO_LOJA.read_text(encoding="utf-8"))
            entradas = dados.get("itens", []) if isinstance(dados, dict) \
                else []
            if isinstance(entradas, dict):
                entradas = [dict(v, id=k) for k, v in entradas.items()
                            if isinstance(v, dict)]
            for entrada in entradas if isinstance(entradas, list) else []:
                if isinstance(entrada, dict) and entrada.get("id"):
                    sid = str(entrada["id"])
                    mesclado = dict(bruto.get(sid, {}))
                    mesclado.update({k: v for k, v in entrada.items()
                                     if k != "id"})
                    bruto[sid] = mesclado
        except Exception as e:
            print("catalogo-loja.json ignorado:", type(e).__name__, e)
    itens = {}
    for sid, item in bruto.items():
        valido = _validar_item_loja(sid, item)
        if valido:
            itens[sid] = valido
    _catalogo_cache.update(mtime=mtime, itens=itens)
    return itens

def catalogo_loja():
    """Payload publico de GET /loja-catalogo.json: itens ordenados
    (destaque primeiro, depois ordem) + versao (hash do conteudo,
    pro cliente/cache saberem se mudou). Inclui inativas com
    ativo=false pro cliente esconder na hora ao sincronizar."""
    itens = sorted(_itens_catalogo_loja().values(),
                   key=lambda i: (not i["destaque"], i["ordem"], i["id"]))
    versao = hashlib.sha256(json.dumps(
        itens, sort_keys=True).encode()).hexdigest()[:16]
    return {"versao": versao, "itens": itens}

def plano_pagamento(gratis, paga, custo_gratis):
    """(ok, usar_gratis, usar_paga): gratis primeiro, 1 paga = 10
    gratis. Espelho de conta.gd plano_pagamento()."""
    gratis, paga = max(0, int(gratis)), max(0, int(paga))
    if custo_gratis <= 0:
        return True, 0, 0
    usar_gratis = min(gratis, custo_gratis)
    falta = custo_gratis - usar_gratis
    usar_paga = -(-falta // PAGA_VALE_GRATIS)  # teto da divisao
    return usar_paga <= paga, usar_gratis, usar_paga

def decidir_compra(carteira, ja_possui, skin, moeda=""):
    """Puro/testavel: (motivo_recusa|None, nova_carteira,
    usar_gratis, usar_paga). carteira = dict atual ou None.
    moeda "gratis"/"paga" (popup da loja): debita SO essa moeda,
    pelo preco dela na tabela do servidor. "" = cliente antigo,
    plano misto gratis-primeiro."""
    if ja_possui:
        return "ja_possui", carteira, 0, 0
    if skin.get("ativo", True) is not True:
        return "fora_da_loja", carteira, 0, 0
    nova = {"gratis": 0, "paga": 0, "xp": 0, "dia": "",
            "bot_hoje": 0, "online_hoje": 0, "ultimo_bot_em": 0}
    if carteira:
        nova.update({k: carteira[k] for k in nova if k in carteira})
    if moeda in ("gratis", "paga"):
        preco = int(skin.get("preco_" + moeda, 0))
        if preco <= 0:
            return "moeda_invalida", carteira, 0, 0
        if int(nova[moeda]) < preco:
            return "saldo_insuficiente", carteira, 0, 0
        usar_gratis = preco if moeda == "gratis" else 0
        usar_paga = preco if moeda == "paga" else 0
        ok = True
    elif moeda:
        return "moeda_invalida", carteira, 0, 0
    else:
        ok, usar_gratis, usar_paga = plano_pagamento(
            nova["gratis"], nova["paga"], int(skin["preco_gratis"]))
    if not ok:
        return "saldo_insuficiente", carteira, 0, 0
    nova["gratis"] = int(nova["gratis"]) - usar_gratis
    nova["paga"] = int(nova["paga"]) - usar_paga
    # Compra tambem da XP de conta: 1 XP por 10 gratis do preco
    # (Dama de Natal 300 -> 30 XP), creditado na mesma transacao.
    nova["xp"] = int(nova["xp"]) + int(skin["preco_gratis"]) // 10
    return None, nova, usar_gratis, usar_paga

def id_transacao_compra(uid, skin_id):
    # Deterministico por uid+skin: retry/repeticao nunca debita 2x
    # (a posse no inventario e a segunda trava, na mesma transacao).
    return hashlib.sha256(f"{uid}:compra:{skin_id}".encode()).hexdigest()[:40]

# Level de conta (formula do dono, 2026-12-18): comeca no 0,
# 0->1 = 500 XP; dai o requisito de cada nivel e 500 x (1 + m),
# com o multiplicador de acrescimo m comecando em 0,3x no 1->2
# (650 XP) e subindo +0,05 por level (1->2: 650, 2->3: 675,
# 3->4: 700, ... +25 XP por level). Teto Lvl 999. XP existente
# continua valendo inteiro — so a leitura do level muda (quem
# tinha XP de level antigo pode cair de numero; nada e apagado).
# Espelho exato em conta.gd (nivel_de_xp/xp_total_para_nivel).
NIVEL_MAXIMO = 999
XP_BASE_NIVEL = 500

def requisito_nivel(nivel):
    """XP pra subir de `nivel` pra nivel+1 (0->1 = 500)."""
    nivel = max(0, int(nivel))
    if nivel == 0:
        return XP_BASE_NIVEL
    # 500 * (1 + 0,3 + 0,05*(nivel-1)), em inteiros: 650 + 25*(nivel-1)
    return 650 + 25 * (nivel - 1)

def xp_total_para_nivel(nivel):
    """XP acumulado minimo pra ESTAR no `nivel` (0..999)."""
    nivel = max(0, min(NIVEL_MAXIMO, int(nivel)))
    if nivel == 0:
        return 0
    # 500 + soma_{k=1}^{nivel-1} (650 + 25*(k-1))
    n = nivel - 1
    return XP_BASE_NIVEL + 650 * n + 25 * n * (n - 1) // 2

def nivel_de_xp(xp):
    xp = max(0, int(xp))
    if xp >= xp_total_para_nivel(NIVEL_MAXIMO):
        return NIVEL_MAXIMO
    # busca binaria no limiar acumulado (formula fechada acima)
    baixo, alto = 0, NIVEL_MAXIMO
    while baixo < alto:
        meio = (baixo + alto + 1) // 2
        if xp_total_para_nivel(meio) <= xp:
            baixo = meio
        else:
            alto = meio - 1
    return baixo

def calcular_recompensa(origem, resultado, dificuldade="medio"):
    """(gratis, xp) da partida; resultado vitoria|empate|derrota."""
    tabela = RECOMPENSAS.get(origem, RECOMPENSAS["bot"])
    gratis, xp = tabela["participacao"]
    if resultado == "vitoria":
        bonus = tabela["vitoria"]
        if isinstance(bonus, dict):
            bonus = bonus.get(dificuldade, bonus["medio"])
        gratis += bonus[0]; xp += bonus[1]
    elif resultado == "empate":
        gratis += tabela["empate"][0]; xp += tabela["empate"][1]
    return gratis, xp

def id_transacao(uid, partida_id):
    # Deterministico: a mesma partida nunca credita duas vezes, nem
    # com retry, nem com os dois lados relatando.
    return hashlib.sha256(f"{uid}:{partida_id}".encode()).hexdigest()[:40]

def _dia_utc(agora):
    return datetime.fromtimestamp(agora, timezone.utc).strftime("%Y-%m-%d")

def decidir_credito(carteira, tx_existe, origem, resultado, dificuldade, agora):
    """Puro/testavel: (motivo_recusa|None, nova_carteira, gratis, xp).
    carteira = dict atual ou None (conta nova). Tetos/cooldown leem os
    contadores gravados na propria carteira (so o servidor escreve)."""
    gratis, xp = calcular_recompensa(origem, resultado, dificuldade)
    if tx_existe:
        return "ja_creditado", carteira, 0, 0
    nova = {"gratis": 0, "paga": 0, "xp": 0, "dia": _dia_utc(agora),
            "bot_hoje": 0, "online_hoje": 0, "ultimo_bot_em": 0}
    if carteira:
        nova.update({k: carteira[k] for k in nova if k in carteira})
    if nova["dia"] != _dia_utc(agora):
        nova.update(dia=_dia_utc(agora), bot_hoje=0, online_hoje=0)
    if origem == "bot":
        if nova["bot_hoje"] >= BOT_TETO_DIA:
            return "teto_diario", carteira, 0, 0
        if agora - int(nova["ultimo_bot_em"] or 0) < BOT_COOLDOWN_SEG:
            return "cooldown", carteira, 0, 0
        nova["bot_hoje"] += 1
        nova["ultimo_bot_em"] = int(agora)
    else:
        if nova["online_hoje"] >= ONLINE_TETO_DIA:
            return "teto_diario", carteira, 0, 0
        nova["online_hoje"] += 1
    nova["gratis"] = int(nova["gratis"]) + gratis
    nova["xp"] = int(nova["xp"]) + xp
    nova["paga"] = int(nova["paga"])  # partida nunca concede paga
    return None, nova, gratis, xp

def carteira_publica(carteira):
    if not carteira:
        return {"gratis": 0, "paga": 0, "xp": 0, "nivel": 0, "verificado": True}
    xp = int(carteira.get("xp", 0))
    return {"gratis": int(carteira.get("gratis", 0)),
            "paga": int(carteira.get("paga", 0)), "xp": xp,
            "nivel": nivel_de_xp(xp), "verificado": True}

# --- ID token do Firebase: validacao com chaves publicas do Google ---
_CERTS_URL = ("https://www.googleapis.com/robot/v1/metadata/x509/"
              "securetoken@system.gserviceaccount.com")
_certs_cache = {"certs": {}, "expira": 0}
_certs_lock = threading.Lock()

def _b64url(dados):
    return base64.urlsafe_b64decode(dados + "=" * (-len(dados) % 4))

def _certs_google():
    agora = time.time()
    with _certs_lock:
        if _certs_cache["certs"] and agora < _certs_cache["expira"]:
            return _certs_cache["certs"]
    with urllib.request.urlopen(_CERTS_URL, timeout=10) as resp:
        certs = json.loads(resp.read())
        controle = resp.headers.get("Cache-Control", "")
    m = re.search(r"max-age=(\d+)", controle)
    with _certs_lock:
        _certs_cache.update(certs=certs,
                            expira=agora + (int(m.group(1)) if m else 3600))
    return certs

def claims_validos(claims, agora, projeto=PROJETO_FIREBASE):
    return (claims.get("aud") == projeto
            and claims.get("iss") == f"https://securetoken.google.com/{projeto}"
            and isinstance(claims.get("sub"), str) and claims["sub"] != ""
            and int(claims.get("exp", 0)) > agora
            and int(claims.get("iat", 0)) <= agora + 300)

def validar_identidade(token):
    """{"uid", "provedor"} se o ID token Firebase for autentico e
    vigente, senao None. provedor = claim firebase.sign_in_provider
    ("google.com" conta Google, "anonymous" convidado) — e ele que
    barra convidado da ranqueada, nao palavra do cliente. Nao
    precisa de segredo: assinatura RS256 contra o certificado
    publico do Google indicado pelo kid."""
    try:
        cab, corpo, assinatura = str(token).split(".")
        header = json.loads(_b64url(cab))
        claims = json.loads(_b64url(corpo))
        if header.get("alg") != "RS256" or not claims_validos(claims, time.time()):
            return None
        pem = _certs_google().get(header.get("kid", ""))
        if not pem:
            return None
        from cryptography import x509
        from cryptography.hazmat.primitives import hashes
        from cryptography.hazmat.primitives.asymmetric import padding
        chave = x509.load_pem_x509_certificate(pem.encode()).public_key()
        chave.verify(_b64url(assinatura), f"{cab}.{corpo}".encode(),
                     padding.PKCS1v15(), hashes.SHA256())
        provedor = str((claims.get("firebase") or {}).get(
            "sign_in_provider", ""))
        return {"uid": claims["sub"], "provedor": provedor}
    except Exception:
        return None

def validar_id_token(token):
    identidade = validar_identidade(token)
    return identidade["uid"] if identidade else None

# --- Firestore via REST com service account (so servidor escreve) ---
# Sem service account nao ha como escrever com seguranca: usar o
# token do jogador exigiria regra permitindo ele escrever o proprio
# saldo (= cheat por REST). Nesse caso creditar() valida/calcula e
# devolve backend_nao_configurado, com tetos e idempotencia
# best-effort em memoria; o cliente cai no saldo local
# nao-verificado. Passo do dono em ECONOMIA.md.
# Ordem da credencial: 1) variavel FIREBASE_SERVICE_ACCOUNT_JSON,
# se existir; 2) Secret File do Render em
# /etc/secrets/firebase-service-account.json (o caminho que o dono
# usa: nao cola JSON em variavel pelo navegador). Nunca no repo/chat.
_sa_cache = {"token": "", "expira": 0}
_memoria = {"tx": set(), "carteiras": {}}
_memoria_lock = threading.Lock()
_FS_BASE = (f"https://firestore.googleapis.com/v1/projects/"
            f"{PROJETO_FIREBASE}/databases/(default)/documents")
_CAMINHO_SERVICE_ACCOUNT_SECRET = Path(
    "/etc/secrets/firebase-service-account.json")

def _service_account():
    bruto = os.environ.get("FIREBASE_SERVICE_ACCOUNT_JSON", "")
    if not bruto:
        try:
            bruto = _CAMINHO_SERVICE_ACCOUNT_SECRET.read_text(
                encoding="utf-8")
        except OSError:
            return None
    try:
        dados = json.loads(bruto)
    except ValueError:
        return None
    if not isinstance(dados, dict):
        return None
    return dados if dados.get("client_email") \
        and dados.get("private_key") else None

def _token_acesso(sa):
    agora = int(time.time())
    if _sa_cache["token"] and agora < _sa_cache["expira"] - 60:
        return _sa_cache["token"]
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import padding
    def seg(obj):
        return base64.urlsafe_b64encode(
            json.dumps(obj, separators=(",", ":")).encode()).rstrip(b"=").decode()
    cab = seg({"alg": "RS256", "typ": "JWT"})
    corpo = seg({"iss": sa["client_email"], "sub": sa["client_email"],
                 "aud": "https://oauth2.googleapis.com/token",
                 "scope": "https://www.googleapis.com/auth/datastore",
                 "iat": agora, "exp": agora + 3600})
    chave = serialization.load_pem_private_key(sa["private_key"].encode(), None)
    assinatura = chave.sign(f"{cab}.{corpo}".encode(),
                            padding.PKCS1v15(), hashes.SHA256())
    jwt = f"{cab}.{corpo}." + base64.urlsafe_b64encode(assinatura).rstrip(b"=").decode()
    pedido = urllib.request.Request(
        "https://oauth2.googleapis.com/token",
        data=urllib.parse.urlencode({
            "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
            "assertion": jwt}).encode())
    with urllib.request.urlopen(pedido, timeout=15) as resp:
        dados = json.loads(resp.read())
    _sa_cache.update(token=dados["access_token"],
                     expira=agora + int(dados.get("expires_in", 3600)))
    return _sa_cache["token"]

def _fs(sa, metodo, caminho, corpo=None):
    pedido = urllib.request.Request(
        _FS_BASE + caminho, method=metodo,
        data=json.dumps(corpo).encode() if corpo is not None else None,
        headers={"Authorization": f"Bearer {_token_acesso(sa)}",
                 "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(pedido, timeout=15) as resp:
            return resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, {}

def _campos(dados):
    saida = {}
    for k, v in dados.items():
        if isinstance(v, bool):
            saida[k] = {"booleanValue": v}
        elif isinstance(v, int):
            saida[k] = {"integerValue": str(v)}
        else:
            saida[k] = {"stringValue": str(v)}
    return saida

def _ler_campos(doc):
    saida = {}
    for k, v in (doc or {}).get("fields", {}).items():
        if "integerValue" in v:
            saida[k] = int(v["integerValue"])
        elif "booleanValue" in v:
            saida[k] = bool(v["booleanValue"])
        elif "stringValue" in v:
            saida[k] = v["stringValue"]
        elif "timestampValue" in v:
            saida[k] = v["timestampValue"]
    return saida

def _creditar_firestore(sa, uid, partida_id, origem, resultado, dificuldade, agora):
    tx_id = id_transacao(uid, partida_id)
    nome_carteira = (f"projects/{PROJETO_FIREBASE}/databases/(default)"
                     f"/documents/carteiras/{uid}")
    nome_tx = (f"projects/{PROJETO_FIREBASE}/databases/(default)"
               f"/documents/transacoes/{tx_id}")
    for _tentativa in range(3):  # conflito de transacao: reler e tentar
        status, dados = _fs(sa, "POST", ":beginTransaction",
                            {"options": {"readWrite": {}}})
        if status != 200:
            raise RuntimeError(f"beginTransaction {status}")
        tx = dados["transaction"]
        q = "?transaction=" + urllib.parse.quote(tx)
        s_c, doc_c = _fs(sa, "GET", f"/carteiras/{uid}{q}")
        s_t, _doc_t = _fs(sa, "GET", f"/transacoes/{tx_id}{q}")
        _s_i, dados_i = _fs(sa, "GET", f"/inventarios/{uid}/skins{q}")
        s_r, doc_r = _fs(sa, "GET", f"/ranqueada/{uid}{q}")
        existentes = [_ler_campos(d) for d in dados_i.get("documents", [])]
        carteira = _ler_campos(doc_c) if s_c == 200 else None
        motivo, nova, gratis, xp = decidir_credito(
            carteira, s_t == 200, origem, resultado, dificuldade, agora)
        if motivo:
            _fs(sa, "POST", ":rollback", {"transaction": tx})
            return {"creditado": False, "motivo": motivo,
                    "gratis_delta": 0, "xp_delta": 0,
                    "carteira": carteira_publica(carteira)}
        nova = dict(nova, versao=1, atualizado_em=datetime.fromtimestamp(
            agora, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
        campos = _campos({k: v for k, v in nova.items()
                          if k != "atualizado_em"})
        campos["atualizado_em"] = {"timestampValue": nova["atualizado_em"]}
        transacao = {"uid": uid, "tipo": "recompensa_partida",
                     "origem": origem, "partida_id": partida_id,
                     "resultado": resultado, "gratis_delta": gratis,
                     "paga_delta": 0, "xp_delta": xp}
        campos_tx = _campos(transacao)
        campos_tx["criado_em"] = {"timestampValue": nova["atualizado_em"]}
        writes = [
            {"update": {"name": nome_carteira, "fields": campos}},
            {"update": {"name": nome_tx, "fields": campos_tx},
             "currentDocument": {"exists": False}}]
        writes += _writes_padrao(uid, existentes, agora)
        snapshot = _write_snapshot_ranqueada(
            uid, doc_r.get("fields") if s_r == 200 else None,
            nova["xp"], agora)
        if snapshot:
            writes.append(snapshot)
        status, _ = _fs(sa, "POST", ":commit",
                        {"transaction": tx, "writes": writes})
        if status == 200:
            return {"creditado": True, "motivo": "", "gratis_delta": gratis,
                    "xp_delta": xp, "carteira": carteira_publica(nova)}
        # 409 = transacao abortada ou tx ja existia (corrida): reler
        # decide ja_creditado na proxima volta.
    return {"creditado": False, "motivo": "conflito", "gratis_delta": 0,
            "xp_delta": 0, "carteira": None}

def _writes_padrao(uid, existentes, agora):
    """Writes (create-only) das skins padrao que faltam no inventario.
    Toda conta comeca com as 6 equipadas; se outra skin da peca ja
    estiver equipada, a padrao entra desequipada. existentes = lista
    de dicts do inventario atual."""
    tem = {d.get("skin_id") for d in existentes}
    equipada_peca = {d.get("peca") for d in existentes if d.get("equipada")}
    carimbo = datetime.fromtimestamp(
        agora, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    writes = []
    for peca in PECAS:
        skin_id = f"padrao_{peca}"
        if skin_id in tem:
            continue
        campos = _campos({"skin_id": skin_id, "raridade": "comum",
                          "peca": peca, "pack": "padrao",
                          "equipada": peca not in equipada_peca})
        campos["obtida_em"] = {"timestampValue": carimbo}
        writes.append({
            "update": {"name": (f"projects/{PROJETO_FIREBASE}/databases/"
                                f"(default)/documents/inventarios/{uid}"
                                f"/skins/{skin_id}"), "fields": campos},
            "currentDocument": {"exists": False}})
    return writes

def garantir_conta(uid):
    """Cria carteira zerada + pack padrao equipado se faltarem
    (idempotente, create-only). Chamado ao autenticar; sem service
    account nao faz nada (cliente garante o padrao na leitura)."""
    sa = _service_account()
    if sa is None or not uid:
        return False
    agora = time.time()
    try:
        for _ in range(2):
            s_c, _ = _fs(sa, "GET", f"/carteiras/{uid}")
            s_i, dados_i = _fs(sa, "GET", f"/inventarios/{uid}/skins")
            existentes = [_ler_campos(d)
                          for d in dados_i.get("documents", [])]
            writes = _writes_padrao(uid, existentes, agora)
            if s_c != 200:
                carimbo = datetime.fromtimestamp(
                    agora, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                campos = _campos({"gratis": 0, "paga": 0, "xp": 0,
                                  "dia": _dia_utc(agora), "bot_hoje": 0,
                                  "online_hoje": 0, "ultimo_bot_em": 0,
                                  "versao": 1})
                campos["atualizado_em"] = {"timestampValue": carimbo}
                writes.append({
                    "update": {"name": (f"projects/{PROJETO_FIREBASE}"
                                        f"/databases/(default)/documents"
                                        f"/carteiras/{uid}"),
                               "fields": campos},
                    "currentDocument": {"exists": False}})
            if not writes:
                return True
            status, _ = _fs(sa, "POST", ":commit", {"writes": writes})
            if status == 200:
                return True
        return False
    except Exception as e:
        print("garantir_conta falhou:", type(e).__name__, e)
        return False

def creditar(uid, partida_id, origem, resultado, dificuldade="medio"):
    """Credita a recompensa (sincrono; chamar via asyncio.to_thread).
    Devolve {creditado, motivo, gratis_delta, xp_delta, carteira}."""
    agora = time.time()
    sa = _service_account()
    if sa is None:
        with _memoria_lock:
            tx_id = id_transacao(uid, partida_id)
            motivo, nova, gratis, xp = decidir_credito(
                _memoria["carteiras"].get(uid), tx_id in _memoria["tx"],
                origem, resultado, dificuldade, agora)
            if motivo:
                return {"creditado": False, "motivo": motivo,
                        "gratis_delta": 0, "xp_delta": 0, "carteira": None}
            _memoria["tx"].add(tx_id)
            _memoria["carteiras"][uid] = nova
            # Nao creditou de verdade: deltas vao pro saldo local
            # nao-verificado do cliente, tetos valem em memoria.
            return {"creditado": False, "motivo": "backend_nao_configurado",
                    "gratis_delta": gratis, "xp_delta": xp, "carteira": None}
    try:
        return _creditar_firestore(sa, uid, partida_id, origem,
                                   resultado, dificuldade, agora)
    except Exception as e:  # rede/credencial: jogo nunca trava por isso
        print("creditar falhou:", type(e).__name__, e)
        gratis, xp = calcular_recompensa(origem, resultado, dificuldade)
        return {"creditado": False, "motivo": "backend_indisponivel",
                "gratis_delta": gratis, "xp_delta": xp, "carteira": None}

def _comprar_firestore(sa, uid, skin_id, skin, agora, moeda=""):
    tx_id = id_transacao_compra(uid, skin_id)
    base = f"projects/{PROJETO_FIREBASE}/databases/(default)/documents"
    nome_carteira = f"{base}/carteiras/{uid}"
    nome_skin = f"{base}/inventarios/{uid}/skins/{skin_id}"
    nome_tx = f"{base}/transacoes/{tx_id}"
    for _tentativa in range(3):  # conflito: reler e tentar de novo
        status, dados = _fs(sa, "POST", ":beginTransaction",
                            {"options": {"readWrite": {}}})
        if status != 200:
            raise RuntimeError(f"beginTransaction {status}")
        tx = dados["transaction"]
        q = "?transaction=" + urllib.parse.quote(tx)
        s_c, doc_c = _fs(sa, "GET", f"/carteiras/{uid}{q}")
        s_s, _doc_s = _fs(sa, "GET", f"/inventarios/{uid}/skins/{skin_id}{q}")
        s_t, _doc_t = _fs(sa, "GET", f"/transacoes/{tx_id}{q}")
        s_r, doc_r = _fs(sa, "GET", f"/ranqueada/{uid}{q}")
        _s_i, dados_i = _fs(sa, "GET", f"/inventarios/{uid}/skins{q}")
        existentes = [_ler_campos(d) for d in dados_i.get("documents", [])]
        carteira = _ler_campos(doc_c) if s_c == 200 else None
        # tx de compra ja existe = ja comprou (mesmo se o doc da
        # skin sumisse): idempotente, nao cobra de novo.
        motivo, nova, usar_gratis, usar_paga = decidir_compra(
            carteira, s_s == 200 or s_t == 200, skin, moeda)
        if motivo:
            _fs(sa, "POST", ":rollback", {"transaction": tx})
            return {"ok": False, "motivo": motivo, "gratis_delta": 0,
                    "paga_delta": 0,
                    "carteira": carteira_publica(carteira)}
        carimbo = datetime.fromtimestamp(
            agora, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        nova = dict(nova, versao=1)
        if not nova.get("dia"):
            nova["dia"] = _dia_utc(agora)
        campos = _campos(nova)
        campos["atualizado_em"] = {"timestampValue": carimbo}
        campos_skin = _campos({"skin_id": skin_id,
                               "raridade": skin["raridade"],
                               "peca": skin["peca"], "pack": skin["pack"],
                               "equipada": False})
        campos_skin["obtida_em"] = {"timestampValue": carimbo}
        campos_tx = _campos({"uid": uid, "tipo": "compra_skin",
                             "origem": "loja", "skin_id": skin_id,
                             "gratis_delta": -usar_gratis,
                             "paga_delta": -usar_paga,
                             "xp_delta": int(skin["preco_gratis"]) // 10})
        campos_tx["criado_em"] = {"timestampValue": carimbo}
        writes = [
            {"update": {"name": nome_carteira, "fields": campos}},
            {"update": {"name": nome_skin, "fields": campos_skin},
             "currentDocument": {"exists": False}},
            {"update": {"name": nome_tx, "fields": campos_tx},
             "currentDocument": {"exists": False}}]
        writes += _writes_padrao(uid, existentes, agora)
        snapshot = _write_snapshot_ranqueada(
            uid, doc_r.get("fields") if s_r == 200 else None,
            nova["xp"], agora)
        if snapshot:
            writes.append(snapshot)
        status, _ = _fs(sa, "POST", ":commit",
                        {"transaction": tx, "writes": writes})
        if status == 200:
            return {"ok": True, "motivo": "",
                    "gratis_delta": -usar_gratis,
                    "paga_delta": -usar_paga,
                    "carteira": carteira_publica(nova)}
        # 409 = corrida (outra compra/credito no meio): reler decide
        # ja_possui/saldo na proxima volta.
    return {"ok": False, "motivo": "conflito", "gratis_delta": 0,
            "paga_delta": 0, "carteira": None}

def comprar(uid, skin_id, moeda=""):
    """Compra de skin (sincrono; chamar via asyncio.to_thread).
    Devolve {ok, motivo, gratis_delta, paga_delta, carteira}.
    Sem service account: backend_nao_configurado, sem cobrar e sem
    conceder (diferente da recompensa, compra nao tem saldo local:
    saldo nao-verificado nao vale na loja)."""
    if skin_id in {f"padrao_{peca}" for peca in PECAS}:
        return {"ok": False, "motivo": "ja_possui",
                "gratis_delta": 0, "paga_delta": 0, "carteira": None}
    skin = _itens_catalogo_loja().get(skin_id)
    if skin is None:
        return {"ok": False, "motivo": "skin_desconhecida",
                "gratis_delta": 0, "paga_delta": 0, "carteira": None}
    sa = _service_account()
    if sa is None:
        return {"ok": False, "motivo": "backend_nao_configurado",
                "gratis_delta": 0, "paga_delta": 0, "carteira": None}
    try:
        return _comprar_firestore(sa, uid, skin_id, skin, time.time(), moeda)
    except Exception as e:  # rede/credencial: nada foi cobrado
        print("comprar falhou:", type(e).__name__, e)
        return {"ok": False, "motivo": "backend_indisponivel",
                "gratis_delta": 0, "paga_delta": 0, "carteira": None}

# --- Migracao de conta local (convidado so neste aparelho) ---
# O saldo local e relato do cliente (arquivo editavel): teto duro
# compativel com o que o bot rende de verdade (max ~200 gratis e
# ~250 xp/dia no teto de 10 partidas) por alguns dias de jogo, e
# paga NUNCA migra (moeda paga local nunca foi comprada de verdade).
# Uma vez so por uid e so pra carteira nova/zerada: quem ja tem
# saldo verificado nao soma relato local por cima.
MIGRACAO_GRATIS_TETO = 1000
MIGRACAO_XP_TETO = 2000

def id_transacao_migracao(uid):
    return hashlib.sha256(f"{uid}:migracao_local".encode()).hexdigest()[:40]

def decidir_migracao(carteira, tx_existe, gratis_local, xp_local, agora):
    """Puro/testavel: (motivo_recusa|None, nova_carteira, gratis, xp).
    carteira = dict atual ou None. Valores locais fora da faixa sao
    cortados no teto (nunca recusam a migracao inteira por isso)."""
    if tx_existe:
        return "ja_migrado", carteira, 0, 0
    if carteira and (int(carteira.get("gratis", 0)) > 0
                     or int(carteira.get("paga", 0)) > 0
                     or int(carteira.get("xp", 0)) > 0):
        return "carteira_existente", carteira, 0, 0
    gratis = max(0, min(MIGRACAO_GRATIS_TETO, int(gratis_local)))
    xp = max(0, min(MIGRACAO_XP_TETO, int(xp_local)))
    nova = {"gratis": gratis, "paga": 0, "xp": xp,
            "dia": _dia_utc(agora), "bot_hoje": 0,
            "online_hoje": 0, "ultimo_bot_em": 0}
    if carteira:  # zerada mas existe (garantir_conta): preserva dia/tetos
        for k in ("dia", "bot_hoje", "online_hoje", "ultimo_bot_em"):
            if k in carteira:
                nova[k] = carteira[k]
    return None, nova, gratis, xp

def _migrar_firestore(sa, uid, gratis_local, xp_local, agora):
    tx_id = id_transacao_migracao(uid)
    base = f"projects/{PROJETO_FIREBASE}/databases/(default)/documents"
    nome_carteira = f"{base}/carteiras/{uid}"
    nome_tx = f"{base}/transacoes/{tx_id}"
    for _tentativa in range(3):
        status, dados = _fs(sa, "POST", ":beginTransaction",
                            {"options": {"readWrite": {}}})
        if status != 200:
            raise RuntimeError(f"beginTransaction {status}")
        tx = dados["transaction"]
        q = "?transaction=" + urllib.parse.quote(tx)
        s_c, doc_c = _fs(sa, "GET", f"/carteiras/{uid}{q}")
        s_t, _doc_t = _fs(sa, "GET", f"/transacoes/{tx_id}{q}")
        _s_i, dados_i = _fs(sa, "GET", f"/inventarios/{uid}/skins{q}")
        existentes = [_ler_campos(d) for d in dados_i.get("documents", [])]
        carteira = _ler_campos(doc_c) if s_c == 200 else None
        motivo, nova, gratis, xp = decidir_migracao(
            carteira, s_t == 200, gratis_local, xp_local, agora)
        if motivo:
            _fs(sa, "POST", ":rollback", {"transaction": tx})
            return {"ok": motivo == "ja_migrado", "motivo": motivo,
                    "gratis_delta": 0, "xp_delta": 0,
                    "carteira": carteira_publica(carteira)}
        carimbo = datetime.fromtimestamp(
            agora, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        campos = _campos(dict(nova, versao=1))
        campos["atualizado_em"] = {"timestampValue": carimbo}
        campos_tx = _campos({"uid": uid, "tipo": "migracao_local",
                             "origem": "conta_local", "partida_id": "",
                             "gratis_delta": gratis, "paga_delta": 0,
                             "xp_delta": xp})
        campos_tx["criado_em"] = {"timestampValue": carimbo}
        writes = [
            {"update": {"name": nome_carteira, "fields": campos}},
            {"update": {"name": nome_tx, "fields": campos_tx},
             "currentDocument": {"exists": False}}]
        writes += _writes_padrao(uid, existentes, agora)
        status, _ = _fs(sa, "POST", ":commit",
                        {"transaction": tx, "writes": writes})
        if status == 200:
            return {"ok": True, "motivo": "", "gratis_delta": gratis,
                    "xp_delta": xp, "carteira": carteira_publica(nova)}
    return {"ok": False, "motivo": "conflito", "gratis_delta": 0,
            "xp_delta": 0, "carteira": None}

def migrar_local(uid, gratis_local, xp_local):
    """Migra o saldo local pra carteira verificada (sincrono; chamar
    via asyncio.to_thread). Sem service account: nada migra e o
    cliente mantem o pendente pra tentar de novo."""
    sa = _service_account()
    if sa is None:
        return {"ok": False, "motivo": "backend_nao_configurado",
                "gratis_delta": 0, "xp_delta": 0, "carteira": None}
    try:
        return _migrar_firestore(sa, uid, gratis_local, xp_local,
                                 time.time())
    except Exception as e:
        print("migrar_local falhou:", type(e).__name__, e)
        return {"ok": False, "motivo": "backend_indisponivel",
                "gratis_delta": 0, "xp_delta": 0, "carteira": None}

# ================= Ranqueada: patentes, pontos, fila =================
# So conta Google (provedor do ID token). Servidor autoritativo:
# valida cada lance (sala comum), deriva as capturas do proprio
# tabuleiro, calcula os pontos e credita em ranqueada/{uid} +
# transacoes/{tx} create-only idempotente por partida — cliente
# nunca escreve ponto/patente (regras: leitura autenticada pra
# leaderboard, escrita so servidor). Calibracao por simulacao
# bot-vs-bot em verificacao-ranqueada/ (script + resultados);
# numeros e tabelas em ECONOMIA.md, secao Ranqueada.
#
# Pontos da partida (detalhamento vai pro cliente):
#   valores: peao 1, cavalo/bispo 3, torre 5, dama 9 (rei nao conta)
#   base = clamp(4*valor_capturado - 3*valor_perdido, 10, 110)
#     (saldo de capturas: capturar soma, perder subtrai um pouco
#     menos; piso 10 = participacao minima, teto 110 anti-farm de
#     partida longa de trocas)
#   bonus de captura dificil = 3 * max(0, valor_capturada -
#     valor_capturante) por captura, teto 36/partida
#     (peao come dama +24, cavalo come dama +18, peao come torre
#     +12, peao come cavalo +6, troca igual 0, dama come peao 0)
#   vitoria: base + bonus + 50% da base (ajuste = base//2)
#   empate:  base + bonus + 10 (pequena quantia pros dois)
#   derrota: perde o bonus e metade da base -> total = base//2
#   Piso coerente: total da partida >= 5 sempre e pontos totais
#   NUNCA diminuem (patente nunca regride); derrota rende pouco,
#   nao pune o acumulado. Depois de Imperador 3 continua somando.
VALOR_PECA_RANQUEADA = {"peao": 1, "cavalo": 3, "bispo": 3,
                        "torre": 5, "dama": 9, "rei": 0}
BASE_RANQUEADA_PISO = 10
BASE_RANQUEADA_TETO = 110
BONUS_CAPTURA_POR_VALOR = 3
BONUS_RANQUEADA_TETO = 36
BONUS_EMPATE_RANQUEADA = 10
RANQUEADA_TETO_PAR_DIA = 6  # partidas creditadas/dia contra o mesmo
                            # oponente (memoria do servidor; anti-farm
                            # de contas combinadas, reseta no restart)

# Escada de nobreza: 16 patentes x 3 estrelas = 48 niveis
# (indice 0 = Escravo 1 ... 47 = Imperador/Imperatriz 3). Mesma
# lista/nomes da UI (scripts/ranqueada_ui.gd, emblemas por
# patente_idx 0-15); nome pelo genero da conta.
PATENTES = [("Escravo", "Escravo"), ("Plebeu", "Plebeu"),
            ("Servo", "Servo"), ("Artesão", "Artesão"),
            ("Comerciante", "Comerciante"),
            ("Escudeiro", "Escudeiro"), ("Cavaleiro", "Cavaleiro"),
            ("Barão", "Baronesa"), ("Visconde", "Vicondessa"),
            ("Conde", "Condessa"), ("Marquês", "Marquesa"),
            ("Duque", "Duquesa"), ("Arquiduque", "Arquiduquesa"),
            ("Príncipe", "Princesa"), ("Rei", "Rainha"),
            ("Imperador", "Imperatriz")]
PATENTE_INDICE_MAXIMO = len(PATENTES) * 3 - 1  # 47

def requisito_patente(indice):
    """Pontos pra subir DO nivel `indice` pro proximo.
    Escravo (indices 0,1,2): 500 cada (Escravo1->2 = 500,
    Escravo3 = 1000 acumulados, Plebeu1 = 1500). De Plebeu em
    diante: 500 x multiplicador, multiplicador comeca 1,5x no
    Plebeu1 e sobe +0,1x por nivel, sem teto (750, 800, 850...;
    Imperador2->3 = 2900; total ate Imperador3 = 81.800 pontos)."""
    indice = max(0, int(indice))
    if indice < 3:
        return 500
    return 750 + 50 * (indice - 3)

def limiar_patente(indice):
    """Pontos acumulados minimos pra ESTAR no nivel `indice`."""
    indice = max(0, min(PATENTE_INDICE_MAXIMO, int(indice)))
    return sum(requisito_patente(i) for i in range(indice))

def patente_de_pontos(pontos, genero="M"):
    """Patente derivada dos pontos acumulados (nunca gravada como
    verdade separada: patente_indice no Firestore e so indice pra
    consulta/leaderboard, recalculado a cada credito)."""
    pontos = max(0, int(pontos))
    indice = 0
    while indice < PATENTE_INDICE_MAXIMO \
            and limiar_patente(indice + 1) <= pontos:
        indice += 1
    nome = PATENTES[indice // 3][1 if genero == "F" else 0]
    estrela = indice % 3 + 1
    limiar = limiar_patente(indice)
    if indice >= PATENTE_INDICE_MAXIMO:
        requisito = None
        faltam = 0
    else:
        requisito = requisito_patente(indice)
        faltam = limiar + requisito - pontos
    return {"indice": indice, "patente_idx": indice // 3,
            "nome": nome, "estrela": estrela, "nivel": estrela,
            "rotulo": f"{nome} {estrela}", "pontos": pontos,
            "pontos_no_nivel": pontos - limiar,
            "pontos_nivel_atual": pontos - limiar,
            "requisito_proximo": requisito,
            "pontos_proximo_nivel": requisito if requisito else 0,
            "faltam": faltam}

def calcular_pontos_ranqueada(capturas, capturas_oponente, resultado):
    """Puro/testavel. capturas = [{capturada, capturante}, ...] do
    jogador; capturas_oponente idem do outro lado (valor perdido).
    resultado vitoria|empate|derrota. Devolve o detalhamento que
    vai pro cliente; base + bonus_aplicado + ajuste == total."""
    valor_capturado = sum(VALOR_PECA_RANQUEADA.get(c["capturada"], 0)
                          for c in capturas)
    valor_perdido = sum(VALOR_PECA_RANQUEADA.get(c["capturada"], 0)
                        for c in capturas_oponente)
    base = max(BASE_RANQUEADA_PISO, min(BASE_RANQUEADA_TETO,
               4 * valor_capturado - 3 * valor_perdido))
    bonus_lista = []
    for c in capturas:
        dif = (VALOR_PECA_RANQUEADA.get(c["capturada"], 0)
               - VALOR_PECA_RANQUEADA.get(c["capturante"], 0))
        if dif > 0:
            bonus_lista.append({"capturada": c["capturada"],
                                "capturante": c["capturante"],
                                "bonus": BONUS_CAPTURA_POR_VALOR * dif})
    bonus = min(BONUS_RANQUEADA_TETO,
                sum(b["bonus"] for b in bonus_lista))
    if resultado == "vitoria":
        ajuste = base // 2
        bonus_aplicado = bonus
    elif resultado == "empate":
        ajuste = BONUS_EMPATE_RANQUEADA
        bonus_aplicado = bonus
    else:  # derrota: perde o bonus e metade da base
        ajuste = -(base - base // 2)
        bonus_aplicado = 0
    return {"resultado": resultado,
            "valor_capturado": valor_capturado,
            "valor_perdido": valor_perdido,
            "saldo_capturas": valor_capturado - valor_perdido,
            "base": base, "bonus_capturas": bonus,
            "bonus_lista": bonus_lista,
            "bonus_aplicado": bonus_aplicado,
            "bonus_perdido": bonus - bonus_aplicado,
            "ajuste_resultado": ajuste,
            "total": base + bonus_aplicado + ajuste}

def id_transacao_ranqueada(uid, partida_id):
    return hashlib.sha256(
        f"{uid}:ranqueada:{partida_id}".encode()).hexdigest()[:40]

def decidir_ranqueada(doc, tx_existe, uid, perfil, resultado, total,
                      xp_conta):
    """Puro/testavel: (motivo_recusa|None, novo_doc|doc_atual).
    doc = ranqueada/{uid} atual ou None (primeira partida)."""
    if tx_existe:
        return "ja_creditado", doc
    novo = {"uid": uid, "nome": perfil["nome"],
            "genero": perfil["genero"], "pontos": 0,
            "patente_indice": 0, "nivel_conta": 0, "xp": 0,
            "vitorias": 0, "empates": 0, "derrotas": 0,
            "partidas": 0, "versao": 1}
    if doc:
        novo.update({k: doc[k] for k in novo if k in doc})
        # nome/genero autoritativos do perfil registrado vencem
        novo["nome"] = perfil["nome"]
        novo["genero"] = perfil["genero"]
    novo["pontos"] = int(novo["pontos"]) + int(total)
    novo["partidas"] = int(novo["partidas"]) + 1
    campo = {"vitoria": "vitorias", "empate": "empates"}.get(
        resultado, "derrotas")
    novo[campo] = int(novo[campo]) + 1
    novo["patente_indice"] = patente_de_pontos(
        novo["pontos"], novo["genero"])["indice"]
    novo["xp"] = int(xp_conta)
    novo["nivel_conta"] = nivel_de_xp(xp_conta)
    return None, novo

def _write_snapshot_ranqueada(uid, campos_brutos, xp_conta, agora):
    """Write que atualiza nivel_conta/xp de ranqueada/{uid} JA
    existente (leaderboard por level nao fica velho quando o XP
    sobe fora da ranqueada: bot, online comum, compra). None se o
    doc nao existe — quem nunca jogou ranqueada nao entra no rank."""
    if not campos_brutos:
        return None
    campos = dict(campos_brutos)
    campos["xp"] = {"integerValue": str(int(xp_conta))}
    campos["nivel_conta"] = {"integerValue": str(nivel_de_xp(xp_conta))}
    campos["atualizado_em"] = {"timestampValue": datetime.fromtimestamp(
        agora, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
    return {"update": {"name": (f"projects/{PROJETO_FIREBASE}/databases/"
                                f"(default)/documents/ranqueada/{uid}"),
                       "fields": campos}}

def _creditar_ranqueada_firestore(sa, uid, partida_id, perfil_fila,
                                  resultado, total, agora):
    tx_id = id_transacao_ranqueada(uid, partida_id)
    base = f"projects/{PROJETO_FIREBASE}/databases/(default)/documents"
    for _tentativa in range(3):
        status, dados = _fs(sa, "POST", ":beginTransaction",
                            {"options": {"readWrite": {}}})
        if status != 200:
            raise RuntimeError(f"beginTransaction {status}")
        tx = dados["transaction"]
        q = "?transaction=" + urllib.parse.quote(tx)
        s_r, doc_r = _fs(sa, "GET", f"/ranqueada/{uid}{q}")
        s_t, _doc_t = _fs(sa, "GET", f"/transacoes/{tx_id}{q}")
        s_p, doc_p = _fs(sa, "GET", f"/perfis/{uid}{q}")
        s_c, doc_c = _fs(sa, "GET", f"/carteiras/{uid}{q}")
        doc = _ler_campos(doc_r) if s_r == 200 else None
        # Nome/genero do perfil registrado (autoritativo); a fila
        # so e reserva se o perfil ainda nao existir.
        perfil = perfil_fila
        if s_p == 200:
            campos_perfil = _ler_campos(doc_p)
            if campos_perfil.get("nome_exibicao"):
                perfil = {"nome": campos_perfil["nome_exibicao"],
                          "genero": campos_perfil.get("genero", "M")}
        xp_conta = int(_ler_campos(doc_c).get("xp", 0)) if s_c == 200 else 0
        pontos_antes = int(doc["pontos"]) if doc else 0
        motivo, novo = decidir_ranqueada(
            doc, s_t == 200, uid, perfil, resultado, total, xp_conta)
        genero = perfil["genero"]
        if motivo:
            _fs(sa, "POST", ":rollback", {"transaction": tx})
            return {"creditado": False, "motivo": motivo,
                    "pontos_antes": pontos_antes,
                    "pontos_totais": pontos_antes,
                    "patente_antes": patente_de_pontos(pontos_antes, genero),
                    "patente_depois": patente_de_pontos(pontos_antes, genero)}
        carimbo = datetime.fromtimestamp(
            agora, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        campos = _campos(novo)
        campos["atualizado_em"] = {"timestampValue": carimbo}
        campos_tx = _campos({"uid": uid, "tipo": "ranqueada_partida",
                             "origem": "ranqueada",
                             "partida_id": partida_id,
                             "resultado": resultado,
                             "pontos_delta": int(total),
                             "gratis_delta": 0, "paga_delta": 0,
                             "xp_delta": 0})
        campos_tx["criado_em"] = {"timestampValue": carimbo}
        writes = [
            {"update": {"name": f"{base}/ranqueada/{uid}",
                        "fields": campos}},
            {"update": {"name": f"{base}/transacoes/{tx_id}",
                        "fields": campos_tx},
             "currentDocument": {"exists": False}}]
        status, _ = _fs(sa, "POST", ":commit",
                        {"transaction": tx, "writes": writes})
        if status == 200:
            return {"creditado": True, "motivo": "",
                    "pontos_antes": pontos_antes,
                    "pontos_totais": novo["pontos"],
                    "patente_antes": patente_de_pontos(pontos_antes, genero),
                    "patente_depois": patente_de_pontos(novo["pontos"], genero)}
    return {"creditado": False, "motivo": "conflito",
            "pontos_antes": None, "pontos_totais": None,
            "patente_antes": None, "patente_depois": None}

def creditar_ranqueada(uid, partida_id, perfil, resultado, total):
    """Credita os pontos (sincrono; via asyncio.to_thread). Sem
    service account NAO inventa saldo local: devolve o calculo com
    creditado=false/backend_nao_configurado e patente desconhecida
    (ponto ranqueado so existe verificado no Firestore)."""
    sa = _service_account()
    if sa is None:
        with _memoria_lock:
            tx_id = id_transacao_ranqueada(uid, partida_id)
            if tx_id in _memoria.setdefault("tx_ranqueada", set()):
                motivo = "ja_creditado"
            else:
                _memoria["tx_ranqueada"].add(tx_id)
                motivo = "backend_nao_configurado"
        return {"creditado": False, "motivo": motivo,
                "pontos_antes": None, "pontos_totais": None,
                "patente_antes": None, "patente_depois": None}
    try:
        return _creditar_ranqueada_firestore(
            sa, uid, partida_id, perfil, resultado, total, time.time())
    except Exception as e:  # rede/credencial: jogo nunca trava
        print("creditar_ranqueada falhou:", type(e).__name__, e)
        return {"creditado": False, "motivo": "backend_indisponivel",
                "pontos_antes": None, "pontos_totais": None,
                "patente_antes": None, "patente_depois": None}

_NOMES_PECA_CHESS = {chess.PAWN: "peao", chess.KNIGHT: "cavalo",
                     chess.BISHOP: "bispo", chess.ROOK: "torre",
                     chess.QUEEN: "dama", chess.KING: "rei"}
_pares_ranqueada_hoje = {}  # (dia, uid_a, uid_b) -> partidas

def _captura_do_lance(tabuleiro, lance):
    """{capturada, capturante} se o lance captura, senao None.
    Derivado do tabuleiro do servidor, antes do push (en passant
    captura peao). Promocao nao muda quem capturou (era peao)."""
    capturante = tabuleiro.piece_at(lance.from_square)
    if capturante is None:
        return None
    if tabuleiro.is_en_passant(lance):
        capturada = "peao"
    else:
        alvo = tabuleiro.piece_at(lance.to_square)
        if alvo is None:
            return None
        capturada = _NOMES_PECA_CHESS[alvo.piece_type]
    return {"capturada": capturada,
            "capturante": _NOMES_PECA_CHESS[capturante.piece_type]}

async def _tentar_parear_ranqueada():
    """FIFO simples: os dois primeiros da fila jogam (sem faixa de
    patente na v1 — com poucos jogadores, esperar faixa mataria a
    fila; revisitar quando houver massa). Cor sorteada."""
    while len(fila_ranqueada) >= 2 and len(salas) < MAX_SALAS:
        a = fila_ranqueada.pop(0)
        b = fila_ranqueada.pop(0)
        if a["uid"] == b["uid"]:  # nao joga contra si mesmo
            fila_ranqueada.insert(0, a)
            return
        codigo = novo_codigo()
        a_brancas = secrets.choice([True, False])
        ordem = [a, b] if a_brancas else [b, a]  # [brancas, pretas]
        sala = {"jogadores": [ordem[0]["ws"], ordem[1]["ws"]],
                "perfis": [{"nome": ordem[0]["nome"],
                            "genero": ordem[0]["genero"]},
                           {"nome": ordem[1]["nome"],
                            "genero": ordem[1]["genero"]}],
                "uids": [ordem[0]["uid"], ordem[1]["uid"]],
                "ranqueada": True, "ranqueada_creditada": False,
                "capturas": [[], []],
                "partida_id": secrets.token_hex(16),
                "recompensada": False,
                "tabuleiro": chess.Board(),
                "iniciou": True, "encerrada": False}
        salas[codigo] = sala
        for i, entrada in enumerate(ordem):
            entrada["estado"].update(codigo=codigo, cor=(i == 0),
                                     uid=entrada["uid"])
            await enviar(entrada["ws"], {
                "tipo": "ranqueada_pareado", "codigo": codigo,
                "cor": "brancas" if i == 0 else "pretas",
                "pronta": True, "fen": sala["tabuleiro"].fen(),
                "partida_id": sala["partida_id"],
                **info_sala(sala, i)})


def _finalizar_abandono(sala, saiu):
    """Abandono ranqueado: derrota de quem saiu, vitoria de quem
    ficou, credito dos dois (idempotente por partida)."""
    if sala.get("ranqueada_creditada") or sala["encerrada"]:
        return False
    sala["ranqueada_creditada"] = True
    sala["encerrada"] = True
    res = ["derrota", "vitoria"] if saiu == 0 else ["vitoria", "derrota"]
    asyncio.create_task(_finalizar_ranqueada(sala, res))
    return True

async def _abandonar_salas_ranqueadas_do_uid(uid, ws_atual):
    """Mesma conta reentrando na fila por OUTRA conexao = abandonou
    a partida ranqueada anterior (ex.: conexao caiu meio-aberta e
    o servidor ainda nao viu o disconnect). Finaliza e credita o
    vencedor na hora, em vez de deixar a sala orfa sem pontos."""
    for sala in list(salas.values()):
        if not sala.get("ranqueada") or not sala["iniciou"]:
            continue
        for i in (0, 1):
            if sala["uids"][i] == uid and sala["jogadores"][i] is not ws_atual:
                outro = sala["jogadores"][1 - i]
                if _finalizar_abandono(sala, i) and outro is not None:
                    await enviar(outro, {"tipo": "oponente_saiu"})

async def _encerrar_gracioso():
    """SIGTERM (deploy/restart no Render): credita as ranqueadas em
    andamento antes de morrer — sala em memoria nao pode virar
    partida sem pontos. Quem ja desconectou perde; os dois
    conectados = empate (ninguem abandonou, o servidor caiu)."""
    tarefas = []
    for sala in list(salas.values()):
        if not sala.get("ranqueada") or not sala["iniciou"] \
                or sala["encerrada"] or sala.get("ranqueada_creditada"):
            continue
        sala["ranqueada_creditada"] = True
        sala["encerrada"] = True
        presentes = [j is not None for j in sala["jogadores"]]
        if presentes == [True, False]:
            res = ["vitoria", "derrota"]
        elif presentes == [False, True]:
            res = ["derrota", "vitoria"]
        else:
            res = ["empate", "empate"]
        tarefas.append(_finalizar_ranqueada(sala, res))
    if tarefas:
        await asyncio.wait_for(
            asyncio.gather(*tarefas, return_exceptions=True), 25)

async def _finalizar_ranqueada(sala, resultados):
    """resultados = [resultado_brancas, resultado_pretas]. Calcula
    do historico de capturas do servidor, credita os dois (quem
    abandonou tambem: o credito e por uid, nao precisa estar
    online) e manda o detalhamento pra quem estiver conectado."""
    uids = sala["uids"]
    if len(_pares_ranqueada_hoje) > 10000:  # poda dias velhos
        hoje = _dia_utc(time.time())
        for chave in [c for c in _pares_ranqueada_hoje if c[0] != hoje]:
            del _pares_ranqueada_hoje[chave]
    chave_par = (_dia_utc(time.time()),) + tuple(sorted(uids))
    partidas_par = _pares_ranqueada_hoje.get(chave_par, 0)
    _pares_ranqueada_hoje[chave_par] = partidas_par + 1
    teto_par = partidas_par >= RANQUEADA_TETO_PAR_DIA
    for i in (0, 1):
        detalhe = calcular_pontos_ranqueada(
            sala["capturas"][i], sala["capturas"][1 - i], resultados[i])
        if teto_par:
            credito = {"creditado": False, "motivo": "teto_par_dia",
                       "pontos_antes": None, "pontos_totais": None,
                       "patente_antes": None, "patente_depois": None}
        else:
            credito = await asyncio.to_thread(
                creditar_ranqueada, uids[i], sala["partida_id"],
                sala["perfis"][i], resultados[i], detalhe["total"])
        print("ranqueada", sala["partida_id"][:8], resultados[i],
              "total", detalhe["total"], "creditado",
              credito.get("creditado"), credito.get("motivo", ""),
              flush=True)
        ws = sala["jogadores"][i]
        if ws is not None:
            await enviar(ws, {"tipo": "resultado_ranqueada",
                              "partida_id": sala["partida_id"],
                              "cor": "brancas" if i == 0 else "pretas",
                              "oponente": sala["perfis"][1 - i],
                              **detalhe, **credito})


async def _recompensar(ws, uid, partida_id, origem, resultado, dificuldade="medio"):
    if not uid or ws is None:
        return
    r = await asyncio.to_thread(creditar, uid, partida_id, origem,
                                resultado, dificuldade)
    await enviar(ws, {"tipo": "recompensa", "origem": origem,
                      "partida_id": partida_id, "resultado": resultado, **r})


async def main():
    porta = int(os.environ.get("PORT", "10000"))
    # ping_interval/timeout: conexao meio-aberta (queda sem FIN) e
    # detectada em ~40s e o abandono ranqueado credita o vencedor,
    # em vez de a sala ficar fantasma por minutos.
    async with websockets.serve(tratar, "0.0.0.0", porta, max_size=MAX_MSG,
                                process_request=processar_http,
                                ping_interval=20, ping_timeout=20):
        loop = asyncio.get_running_loop()
        parar = loop.create_future()
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(
                    sig, lambda: parar.done() or parar.set_result(None))
            except (NotImplementedError, RuntimeError):
                pass
        await parar
        await _encerrar_gracioso()

if __name__ == "__main__":
    asyncio.run(main())
