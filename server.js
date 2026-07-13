const express = require('express');
const puppeteer = require('puppeteer-extra');
const StealthPlugin = require('puppeteer-extra-plugin-stealth');
const NodeCache = require('node-cache');
const rateLimit = require('express-rate-limit');

puppeteer.use(StealthPlugin());
const app = express();
const rucCache = new NodeCache({ stdTTL: 86400 });

// 1. Configuración del Rate Limit (15 peticiones por minuto)
const limiter = rateLimit({
    windowMs: 1 * 60 * 1000,
    max: 15,
    message: { success: false, message: "Demasiadas peticiones, intenta en un minuto." },
    standardHeaders: true,
    legacyHeaders: false,
});

app.use(express.json());

app.use((req, res, next) => {
    const start = Date.now();
    res.on('finish', () => {
        const duration = Date.now() - start;
        console.log(`[${new Date().toLocaleString()}] ${req.method} ${req.url} - ${res.statusCode} (${duration}ms)`);
    });
    next();
});

// ============================================================================
// BROWSER SINGLETON (v2): UN solo Chrome persistente para todo el servicio.
// Antes se lanzaba un Chrome por consulta: con 2+ consultas simultáneas el
// contenedor se quedaba sin memoria/procesos → "spawn ... EAGAIN".
// Ahora: un browser compartido + una pestaña por consulta (se cierra al final).
// Si Chrome muere o se desconecta, se relanza automáticamente en la próxima.
// ============================================================================
const LAUNCH_ARGS = [
    '--no-sandbox',
    '--disable-setuid-sandbox',
    '--disable-dev-shm-usage',      // crítico en contenedores: /dev/shm es diminuto
    '--disable-gpu',
    '--no-zygote',                  // menos procesos hijos
    '--no-first-run',
    '--disable-extensions',
    '--disable-background-networking',
    '--disable-default-apps',
    '--disable-sync',
    '--disable-translate',
    '--mute-audio',
    '--hide-scrollbars',
    '--metrics-recording-only',
];

let _browser = null;       // instancia compartida
let _launching = null;     // promesa de lanzamiento en curso (evita lanzamientos dobles)

async function getBrowser() {
    // Si hay un browser vivo y conectado, reutilizarlo.
    if (_browser && _browser.connected !== false && _browser.isConnected && _browser.isConnected()) {
        return _browser;
    }
    // Si otro pedido ya lo está lanzando, esperar esa misma promesa.
    if (_launching) return _launching;

    _launching = (async () => {
        // Hasta 2 intentos de lanzamiento (el primero puede fallar si el
        // contenedor está bajo presión momentánea de memoria).
        let lastErr = null;
        for (let intento = 1; intento <= 2; intento++) {
            try {
                console.log(`[Browser] Lanzando Chrome compartido (intento ${intento})...`);
                const b = await puppeteer.launch({ headless: "new", args: LAUNCH_ARGS });
                b.on('disconnected', () => {
                    console.warn('[Browser] Chrome se desconectó. Se relanzará en la próxima consulta.');
                    if (_browser === b) _browser = null;
                });
                _browser = b;
                console.log('[Browser] ✅ Chrome listo (PID compartido para todas las consultas).');
                return b;
            } catch (e) {
                lastErr = e;
                console.error(`[Browser] Falló el lanzamiento (intento ${intento}): ${e.message}`);
                await new Promise(r => setTimeout(r, 2500));
            }
        }
        throw lastErr || new Error('No se pudo lanzar Chrome');
    })();

    try {
        return await _launching;
    } finally {
        _launching = null;
    }
}

// Si una consulta detecta que el browser murió a mitad de camino, lo marca
// para que la siguiente lo relance limpio.
async function resetBrowser() {
    const b = _browser;
    _browser = null;
    if (b) { try { await b.close(); } catch (e) { } }
}

// AUTO-CIERRE POR INACTIVIDAD (v2.1): si no hay consultas por 3 minutos, se
// cierra Chrome para liberar memoria. La próxima consulta lo relanza (~3s).
// Así el contenedor vive ligero entre ráfagas y no muere por OOM.
const IDLE_CLOSE_MS = 3 * 60 * 1000;
let _idleTimer = null;
function programarCierreIdle() {
    if (_idleTimer) clearTimeout(_idleTimer);
    _idleTimer = setTimeout(async () => {
        if (_enCola === 0 && _browser) {
            console.log('[Browser] 3 min sin consultas — cerrando Chrome para liberar memoria.');
            await resetBrowser();
        }
    }, IDLE_CLOSE_MS);
}

// ============================================================================
// COLA DE CONSULTAS (concurrencia 1): las consultas se procesan DE A UNA.
// Si llegan 8 RUCs del webhook al mismo tiempo, se forman en fila en vez de
// intentar abrir 8 páginas a la vez. Cada trabajo tiene timeout duro.
// ============================================================================
const COLA_MAX = 50;            // tope de la fila (protección contra avalanchas)
const JOB_TIMEOUT_MS = 90000;   // timeout duro por consulta (90s)
let _cadena = Promise.resolve();
let _enCola = 0;
let _procesadas = 0;

function encolar(fn) {
    if (_enCola >= COLA_MAX) {
        return Promise.reject(Object.assign(new Error('Cola de consultas llena, reintenta en unos minutos'), { colaLlena: true }));
    }
    _enCola++;
    const puesto = _enCola;
    console.log(`[Cola] Trabajo encolado (posición ${puesto}, en fila: ${_enCola})`);
    const resultado = _cadena.then(async () => {
        try {
            return await Promise.race([
                fn(),
                new Promise((_, rej) => setTimeout(() => rej(new Error('Timeout de consulta (90s) — SUNAT no respondió a tiempo')), JOB_TIMEOUT_MS))
            ]);
        } finally {
            _enCola--;
            _procesadas++;
            programarCierreIdle(); // reinicia el reloj de inactividad tras cada consulta
        }
    });
    // La cadena sigue aunque este trabajo falle (nunca se rompe la fila).
    _cadena = resultado.catch(() => { });
    return resultado;
}

function pruneEmpty(value) {
    const isBlankString = (v) => typeof v === 'string' && (v.trim() === '' || v.trim() === '-' || v.trim().toUpperCase() === 'N/A' || v.trim().toUpperCase() === 'NO REGISTRADO');
    if (value == null) return undefined;
    if (Array.isArray(value)) {
        const cleaned = value
            .map(v => pruneEmpty(v))
            .filter(v => v !== undefined);
        return cleaned.length ? cleaned : undefined;
    }
    if (typeof value === 'object') {
        const out = {};
        for (const [k, v] of Object.entries(value)) {
            const cleaned = pruneEmpty(v);
            if (cleaned !== undefined && !isBlankString(cleaned)) out[k] = cleaned;
        }
        return Object.keys(out).length ? out : undefined;
    }
    if (isBlankString(value)) return undefined;
    return value;
}

async function runScraper(id, tipo) {
    console.log(`[Scraper] Iniciando consulta ${tipo}: ${id}`);
    const browser = await getBrowser();   // ← Chrome COMPARTIDO (antes: launch por consulta)
    let page = null;

    try {
        page = await browser.newPage();   // una pestaña por consulta, no un Chrome por consulta

        const selectors = {
            ruc: ['#txtRuc', 'input[name="txtRuc"]', 'input[id*="txtRuc"]'],
            dniTab: ['#btnPorDocumento', '[id*="btnPorDocumento"]', '[name="btnPorDocumento"]'],
            dni: ['#txtNumeroDocumento', 'input[name="txtNumeroDocumento"]', 'input[id*="txtNumeroDocumento"]'],
            accept: ['#btnAceptar', 'input#btnAceptar', '[name="btnAceptar"]', 'input[name="btnAceptar"]', 'button#btnAceptar']
        };

        const waitFirstSelector = async (ctx, selectorList, timeoutMs) => {
            const perTry = Math.max(500, Math.floor(timeoutMs / Math.max(1, selectorList.length)));
            for (const selector of selectorList) {
                try {
                    await ctx.waitForSelector(selector, { timeout: perTry, visible: true }).catch(() => ctx.waitForSelector(selector, { timeout: perTry }));
                    return selector;
                } catch {
                }
            }
            return '';
        };

        const findContext = async (selectorList, timeoutMs = 15000) => {
            const deadline = Date.now() + timeoutMs;
            while (Date.now() < deadline) {
                for (const frame of page.frames()) {
                    for (const selector of selectorList) {
                        try {
                            const el = await frame.$(selector);
                            if (el) return frame;
                        } catch {
                        }
                    }
                }
                await new Promise(r => setTimeout(r, 250));
            }
            return page;
        };

        const clickAccept = async (ctx, timeoutMs = 15000) => {
            const acceptSelector = await waitFirstSelector(ctx, selectors.accept, timeoutMs);
            if (acceptSelector) {
                await ctx.click(acceptSelector);
                return;
            }

            const xpaths = [
                `//input[translate(normalize-space(@value),'ACEPTAR','aceptar')='aceptar']`,
                `//button[contains(translate(normalize-space(string(.)),'ACEPTAR','aceptar'),'aceptar')]`,
                `//*[self::a or self::button][contains(translate(normalize-space(string(.)),'ACEPTAR','aceptar'),'aceptar')]`
            ];
            for (const xp of xpaths) {
                try {
                    const handles = await ctx.$x(xp);
                    if (handles && handles[0]) {
                        await handles[0].click();
                        return;
                    }
                } catch {
                }
            }

            const bodyText = await ctx.evaluate(() => (document.body && document.body.innerText) ? document.body.innerText : '').catch(() => '');
            const hint = (bodyText || '').slice(0, 500).replace(/\s+/g, ' ').trim();
            throw new Error(`No element found for selector: #btnAceptar${hint ? ` | Vista: ${hint}` : ''}`);
        };

        const waitForResult = async (timeoutMs = 20000) => {
            const deadline = Date.now() + timeoutMs;
            while (Date.now() < deadline) {
                for (const frame of page.frames()) {
                    try {
                        const alert = await frame.$('.alert-danger');
                        if (alert) return { type: 'alert', frame };
                        const list = await frame.$('.aRucs');
                        if (list) return { type: 'list', frame };
                        const group = await frame.$('.list-group');
                        if (group) return { type: 'data', frame };
                    } catch {
                    }
                }
                await new Promise(r => setTimeout(r, 250));
            }
            return { type: 'timeout', frame: page };
        };

        await page.setUserAgent('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36');
        await page.goto('https://e-consultaruc.sunat.gob.pe/cl-ti-itmrconsruc/FrameCriterioBusquedaWeb.jsp', {
            waitUntil: 'domcontentloaded'
        });

        const innerUrl = await page.evaluate(() => {
            const el = document.querySelector('frame[src], iframe[src]');
            if (!el) return '';
            const src = el.getAttribute('src') || '';
            try {
                return new URL(src, location.href).href;
            } catch {
                return '';
            }
        });
        if (innerUrl) {
            await page.goto(innerUrl, { waitUntil: 'domcontentloaded' });
        }
        let ctx = await findContext([...selectors.ruc, ...selectors.dniTab, ...selectors.accept, ...selectors.dni], 20000);

        if (tipo === 'DNI') {
            const tabSel = await waitFirstSelector(ctx, selectors.dniTab, 20000);
            if (!tabSel) throw new Error('No se encontró la pestaña de búsqueda por DNI (SUNAT cambió la página o hay bloqueo).');
            await ctx.click(tabSel);

            const dniSel = await waitFirstSelector(ctx, selectors.dni, 20000);
            if (!dniSel) throw new Error('No se encontró el campo de DNI (SUNAT cambió la página o hay bloqueo).');
            await ctx.focus(dniSel);
            await ctx.click(dniSel, { clickCount: 3 }).catch(() => null);
            await ctx.type(dniSel, id, { delay: 100 });
        } else {
            const rucSel = await waitFirstSelector(ctx, selectors.ruc, 20000);
            if (!rucSel) throw new Error('No se encontró el campo de RUC (SUNAT cambió la página o hay bloqueo).');
            await ctx.focus(rucSel);
            await ctx.click(rucSel, { clickCount: 3 }).catch(() => null);
            await ctx.type(rucSel, id, { delay: 50 });
        }

        await Promise.allSettled([
            clickAccept(ctx, 20000),
            page.waitForNavigation({ waitUntil: 'networkidle2', timeout: 15000 }).catch(() => null)
        ]);

        const firstResult = await waitForResult(25000);
        if (firstResult.type === 'alert') {
            const msg = await firstResult.frame.evaluate(() => {
                const el = document.querySelector('.alert-danger');
                return el ? el.innerText.replace(/\s+/g, ' ').trim() : '';
            }).catch(() => '');
            if (msg) return { success: false, message: `SUNAT dice: ${msg}` };
        }
        if (firstResult.type === 'timeout') {
            throw new Error('SUNAT no devolvió resultado (posible bloqueo/captcha o cambio de página).');
        }

        const listaSelector = '.aRucs';
        let resultCtx = firstResult.frame || await findContext([listaSelector, '.list-group'], 20000);
        const esLista = await resultCtx.$(listaSelector);

        if (esLista) {
            await Promise.all([
                resultCtx.click(listaSelector),
                page.waitForNavigation({ waitUntil: 'networkidle2', timeout: 15000 }).catch(() => null)
            ]);
        }

        const afterList = await waitForResult(25000);
        if (afterList.type === 'alert') {
            const msg = await afterList.frame.evaluate(() => {
                const el = document.querySelector('.alert-danger');
                return el ? el.innerText.replace(/\s+/g, ' ').trim() : '';
            }).catch(() => '');
            if (msg) return { success: false, message: `SUNAT dice: ${msg}` };
        }
        if (afterList.type === 'timeout') {
            throw new Error('SUNAT no devolvió datos (posible bloqueo/captcha o cambio de página).');
        }

        resultCtx = afterList.frame || await findContext(['.list-group'], 20000);
        await resultCtx.waitForSelector('.list-group', { timeout: 20000 });

        const datos = await resultCtx.evaluate(() => {
            const normalize = (s) =>
                (s || '')
                    .normalize('NFD')
                    .replace(/[\u0300-\u036f]/g, '')
                    .replace(/\s+/g, ' ')
                    .trim()
                    .toLowerCase();

            const normalizeLabel = (s) => normalize(s).replace(/:$/g, '').trim();

            const collapseText = (s) =>
                (s || '')
                    .replace(/\r/g, '')
                    .replace(/[ \t]+\n/g, '\n')
                    .replace(/\n{2,}/g, '\n')
                    .replace(/[ \t]{2,}/g, ' ')
                    .trim();

            const asLines = (s) =>
                collapseText(s)
                    .split('\n')
                    .map(x => x.trim())
                    .filter(Boolean);

            const items = Array.from(document.querySelectorAll('.list-group-item'));
            const pairs = [];

            for (const item of items) {
                const headings = Array.from(item.querySelectorAll('h4.list-group-item-heading'));
                for (const h of headings) {
                    const labelRaw = h.innerText || '';
                    const label = normalizeLabel(labelRaw);
                    if (!label) continue;

                    let valueContainer = null;
                    const parent = h.parentElement;
                    const row = h.closest('.row');

                    if (parent && parent.nextElementSibling) {
                        valueContainer = parent.nextElementSibling;
                    } else if (row) {
                        const cols = Array.from(row.children);
                        const idx = cols.findIndex(c => c.contains(h));
                        if (idx >= 0 && cols[idx + 1]) valueContainer = cols[idx + 1];
                    }

                    if (!valueContainer) {
                        valueContainer = h.parentElement?.querySelector('.list-group-item-text') || h.nextElementSibling;
                    }

                    const valueText = collapseText(valueContainer?.innerText || '');
                    if (!valueText) continue;
                    pairs.push({ label, value: valueText });
                }
            }

            const getByIncludes = (needles) => {
                const hits = pairs
                    .filter(p => needles.some(n => p.label.includes(n)))
                    .map(p => p.value)
                    .filter(Boolean);
                if (!hits.length) return '';
                const merged = collapseText(hits.join('\n'));
                return merged;
            };

            const rucFull = getByIncludes(['numero de ruc']);
            const ruc = (rucFull.split('-')[0] || '').trim();
            const razonSocial = (rucFull.split('-').slice(1).join('-') || '').trim();

            const fechaBlock = getByIncludes(['fecha de inscripcion', 'fecha de inicio de actividades']);
            const fechaInscripcion = getByIncludes(['fecha de inscripcion']) || (fechaBlock.match(/fecha de inscripcion\s*:?\s*([0-9/]+)/i)?.[1] || '');
            const fechaInicioActividades = getByIncludes(['fecha de inicio de actividades']) || (fechaBlock.match(/fecha de inicio de actividades\s*:?\s*([0-9/]+)/i)?.[1] || '');

            return {
                ruc,
                razonSocial,
                tipoContribuyente: getByIncludes(['tipo contribuyente']),
                tipoDocumento: getByIncludes(['tipo de documento']),
                nombreComercial: getByIncludes(['nombre comercial']),
                fechaInscripcion,
                fechaInicioActividades,
                estado: getByIncludes(['estado del contribuyente', 'estado']),
                condicion: getByIncludes(['condicion del contribuyente', 'condicion']),
                domicilioFiscal: getByIncludes(['domicilio fiscal']),
                sistemaEmisionComprobante: getByIncludes(['sistema emision de comprobante']),
                actividadComercioExterior: getByIncludes(['actividad comercio exterior']),
                sistemaContabilidad: getByIncludes(['sistema contabilidad']),
                actividadesEconomicas: asLines(getByIncludes(['actividad(es) economica', 'actividad(es) economicas', 'actividades economica', 'actividades economicas'])),
                comprobantesImpresion: asLines(getByIncludes(['comprobantes de pago c/aut. de impresion', 'comprobantes de pago c/aut. de impresión', 'comprobantes de pago'])),
                sistemaEmisionElectronica: asLines(getByIncludes(['sistema de emision electronica', 'sistema de emision electrónica'])),
                emisorElectronicoDesde: getByIncludes(['emisor electronico desde', 'emisor electrónico desde']),
                comprobantesElectronicos: getByIncludes(['comprobantes electronicos', 'comprobantes electrónicos'])
            };
        });

        console.log(`[Scraper] ✅ Finalizado con éxito para: ${id}`);
        return { success: true, data: pruneEmpty(datos) || {} };
    } catch (e) {
        console.error(`[Scraper] Error: ${e.message}`);
        // Si el error es del browser (murió/desconectado), resetearlo para que
        // la siguiente consulta lo relance limpio.
        const msg = String(e.message || '');
        if (/Target closed|Session closed|Browser|disconnected|Protocol error/i.test(msg)) {
            console.warn('[Browser] Error de navegador detectado — se reiniciará Chrome.');
            await resetBrowser();
        }
        return { success: false, message: "Error en Scraper: " + e.message, retriable: true };
    } finally {
        // Solo se cierra la PESTAÑA. El Chrome compartido queda vivo.
        if (page) { try { await page.close(); } catch (e) { } }
    }
}

// Consulta encolada: concurrencia 1 (una a la vez) + timeout duro.
function consultarEnCola(id, tipo) {
    return encolar(() => runScraper(id, tipo));
}

// 3. Aplicar limiter a las rutas
app.post('/consultar-ruc', limiter, async (req, res) => {
    const raw = req.body?.ruc ?? req.body?.id;
    const ruc = (typeof raw === 'string' || typeof raw === 'number') ? String(raw).trim() : '';
    if (!ruc) return res.status(400).json({ success: false, message: "Campo 'ruc' requerido" });

    const cached = rucCache.get(ruc);
    if (cached) {
        console.log(`[Cache] Hit para RUC: ${ruc}`);
        return res.json({ success: true, fromCache: true, data: cached });
    }

    try {
        const result = await consultarEnCola(ruc, 'RUC');
        if (result.success) rucCache.set(ruc, result.data);
        res.json(result);
    } catch (e) {
        const status = e.colaLlena ? 503 : 500;
        res.status(status).json({ success: false, message: e.message, retriable: true });
    }
});

app.post('/consultar-dni', limiter, async (req, res) => {
    const raw = req.body?.dni ?? req.body?.id;
    const dni = (typeof raw === 'string' || typeof raw === 'number') ? String(raw).trim() : '';
    if (!dni) return res.status(400).json({ success: false, message: "Campo 'dni' requerido" });

    const cached = rucCache.get(`DNI_${dni}`);
    if (cached) {
        console.log(`[Cache] Hit para DNI: ${dni}`);
        return res.json({ success: true, fromCache: true, data: cached });
    }

    try {
        const result = await consultarEnCola(dni, 'DNI');
        if (result.success) rucCache.set(`DNI_${dni}`, result.data);
        res.json(result);
    } catch (e) {
        const status = e.colaLlena ? 503 : 500;
        res.status(status).json({ success: false, message: e.message, retriable: true });
    }
});

// Salud del servicio: estado del browser y de la cola (para monitoreo).
app.get('/health', (req, res) => {
    res.json({
        ok: true,
        browser: !!(_browser && _browser.isConnected && _browser.isConnected()),
        enCola: _enCola,
        procesadas: _procesadas,
        cacheKeys: rucCache.keys().length,
        memoriaMB: Math.round(process.memoryUsage().rss / 1048576)
    });
});

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => {
    console.log('==========================================');
    console.log(`>>> Servicio activo en PUERTO ${PORT} <<<`);
    console.log('v2.1: browser lazy + cola concurrencia 1 + auto-cierre idle');
    console.log(`Memoria al arrancar: ${Math.round(process.memoryUsage().rss / 1048576)} MB`);
    console.log('==========================================');
    // v2.1: Chrome NO se lanza al arrancar (lazy). Se lanza con la primera
    // consulta y se cierra solo tras 3 min de inactividad. El contenedor
    // queda ligero en reposo (evita el OOM-kill de Railway).
});
