require("dotenv").config();
const express = require("express");
const mysql = require("mysql2/promise");
const cors = require("cors");
const multer = require("multer");

const sharp = require("sharp");
const crypto = require("crypto");
const { S3Client, PutObjectCommand, DeleteObjectCommand } = require("@aws-sdk/client-s3");

// ⚡ Límite de concurrencia y caché desactivado en Sharp para evitar OOM en Render
sharp.concurrency(1);
sharp.cache(false);

const app = express();

// ==========================================
// 1. CORS SIEMPRE PRIMERO
// ==========================================
app.use(cors());

// Parsers (5mb es suficiente si las fotos van por multipart; sube a 10mb solo si aún hay legacy base64)
app.use(express.json({ limit: "5mb" }));
app.use(express.urlencoded({ limit: "5mb", extended: true }));
app.use("/uploads", express.static("uploads", { maxAge: "1d" }));

// ==========================================
// 2. POOL MYSQL BLINDADO
// ==========================================
const db = mysql.createPool({
  host: process.env.DB_HOST || "localhost",
  port: Number(process.env.DB_PORT) || 8889,
  user: process.env.DB_USER || "root",
  password: process.env.DB_PASSWORD || "root",
  database: process.env.DB_NAME || "prue",
  connectionLimit: Number(process.env.DB_POOL_LIMIT) || 15,
  waitForConnections: true,
  queueLimit: 150, // Evita acumulación infinita de peticiones en RAM si MySQL se satura
  connectTimeout: 10000,
  enableKeepAlive: true,
  keepAliveInitialDelay: 10000,
  timezone: "-05:00",
});

// ==========================================
// 3. MULTER CON FILTRO DE IMÁGENES
// ==========================================
const upload = multer({
  storage: multer.memoryStorage(),
  limits: {
    fileSize: 5 * 1024 * 1024, // 5MB máximo
    files: 1,
  },
  fileFilter: (req, file, cb) => {
    if (file.mimetype && file.mimetype.startsWith("image/")) {
      return cb(null, true);
    }
    cb(new Error("Solo se permiten archivos de imagen."));
  },
});

// ==========================================
// 4. CLOUDFLARE R2 CLIENT
// ==========================================
const r2Client = new S3Client({
  region: "auto",
  endpoint: `https://${process.env.R2_ACCOUNT_ID}.r2.cloudflarestorage.com`,
  credentials: {
    accessKeyId: process.env.R2_ACCESS_KEY_ID,
    secretAccessKey: process.env.R2_SECRET_ACCESS_KEY,
  },
});

const BUCKET_NAME = process.env.R2_BUCKET_NAME;
const PUBLIC_DOMAIN = (process.env.R2_PUBLIC_DOMAIN || "").replace(/\/+$/, "");

function limpiarUrlR2(input) {
  if (!input) return null;
  let texto = typeof input === "string" ? input : JSON.stringify(input);

  const matchMarkdown = texto.match(/\[([^\]]+)\]\((https?:\/\/[^\s\)]+)\)/);
  if (matchMarkdown && matchMarkdown[2]) {
    texto = matchMarkdown[2];
  } else {
    const matchParentesis = texto.match(/\((https?:\/\/[^\s\)]+)\)/);
    if (matchParentesis && matchParentesis[1]) {
      texto = matchParentesis[1];
    }
  }

  texto = texto.replace(/[\[\]'"]+/g, "").trim();

  const domainHost = PUBLIC_DOMAIN
    ? PUBLIC_DOMAIN.replace(/^https?:\/\//, "")
    : "pub-bce5ad6110584baca6912e8944cd2051.r2.dev";

  if (texto.includes(domainHost)) {
    const partes = texto.split("https://");
    const parteValida = [...partes].reverse().find((p) => p.includes(domainHost));
    if (parteValida) {
      texto = "https://" + parteValida;
    }
  }

  const matchHttp = texto.match(/(https?:\/\/[^\s\)]+)/);
  if (!matchHttp) return null;

  return matchHttp[1].split("?")[0];
}
// ==========================================
// HELPER FECHA PERÚ Y CACHÉ DE CATÁLOGOS
// ==========================================
function obtenerFechaHoraPeru(date = new Date()) {
  const parts = new Intl.DateTimeFormat("en-CA", {
    timeZone: "America/Lima",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hourCycle: "h23",
  }).formatToParts(date);

  const map = Object.fromEntries(parts.map((p) => [p.type, p.value]));
  return {
    anio: map.year,
    mes: map.month,
    dia: map.day,
    fecha: `${map.year}-${map.month}-${map.day}`,
    fechaHora: `${map.year}-${map.month}-${map.day} ${map.hour}:${map.minute}:${map.second}`,
  };
}

const CATALOGOS_TTL_MS = 15 * 60 * 1000; // 15 minutos
const MAX_CACHE_ENTRIES = 300; // Tope de seguridad para no saturar 512 MB RAM

const catalogosCache = new Map();
const catalogosInFlight = new Map();

async function obtenerConCache(cacheKey, fetcher, ttlMs = CATALOGOS_TTL_MS, forceRefresh = false) {
  const now = Date.now();
  const cached = catalogosCache.get(cacheKey);

  if (!forceRefresh && cached && cached.expiresAt > now) {
    return cached.data;
  }

  let promise = !forceRefresh ? catalogosInFlight.get(cacheKey) : null;
  if (!promise) {
    promise = Promise.resolve()
      .then(fetcher)
      .then((data) => {
        // Limpieza de expirados / exceso de entradas para proteger la RAM
        if (catalogosCache.size >= MAX_CACHE_ENTRIES) {
          for (const [k, v] of catalogosCache.entries()) {
            if (v.expiresAt <= Date.now()) catalogosCache.delete(k);
          }
          // Si sigue lleno, borra el más antiguo (FIFO)
          if (catalogosCache.size >= MAX_CACHE_ENTRIES) {
            const oldestKey = catalogosCache.keys().next().value;
            catalogosCache.delete(oldestKey);
          }
        }

        catalogosCache.set(cacheKey, { data, expiresAt: Date.now() + ttlMs });
        return data;
      })
      .finally(() => {
        catalogosInFlight.delete(cacheKey);
      });
    catalogosInFlight.set(cacheKey, promise);
  }

  try {
    return await promise;
  } catch (err) {
    if (cached) return cached.data; // Fallback si MySQL falla momentáneamente
    throw err;
  }
}
// ==========================================
// 📸 ENDPOINT NUEVO: SUBIR FOTO ADJUNTA INDIVIDUAL
// ==========================================
// 1. ENDPOINT DE REGISTRO PRINCIPAL DE OCURRENCIAS
// ==========================================
app.post("/ocurrencias/registrar/modr2", async (req, res) => {
  let connection;
  try {
    const {
      id_usuario,
      id_lugar,
      id_modalidad,
      id_origen,
      id_camara,
      id_tipop,
      id_modalidadp,
      descripcion,
      hora_alerta,
      hora_llegada,
      hora_repliegue,
      latitud_gps,
      longitud_gps,
      nombre_punto_gps,
      referencia,
      unidad_encargada,
      fecha_evento,
      grupo,
      turno,
      fotos,
      estadoOcurrencia,
      vehiculos_detalle,
      id_personal_ids,
      detalle_llamada,
      agresores_detalle,
      victimas_detalle,
      entidades_detalle,
    } = req.body || {};

    if (!id_usuario || !id_lugar || !id_modalidad || !descripcion || !fecha_evento) {
      return res.status(400).json({
        success: false,
        error: "Faltan campos obligatorios (usuario, lugar, modalidad, descripción o fecha).",
      });
    }

    if (String(descripcion).length > 3000) {
      return res.status(400).json({
        success: false,
        error: "La descripción excede el límite permitido.",
      });
    }

    if (Array.isArray(fotos) && fotos.length > 10) {
      return res.status(400).json({
        success: false,
        error: "Se excedió el máximo de fotos permitidas por registro.",
      });
    }

    connection = await db.getConnection();
    await connection.beginTransaction();

    const { fechaHora: fechaReportePeru } = obtenerFechaHoraPeru();

    // 1. INSERTAR OCURRENCIA PRINCIPAL
    const sqlOcurrencia = `INSERT INTO ocurrencia_registro (
      descripcion, hora_alerta, hora_llegada, hora_repliegue, 
      id_lugar, id_usuario, id_modalidad, id_modalidad_inicial, 
      id_origen, id_tipop, id_modalidadp, latitud_gps, longitud_gps, 
      nombre_punto_gps, referencia, unidad_encargada, 
      fecha_reporte, fecha_evento, estado, grupo, turno
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`;

    const [resOcurrencia] = await connection.query(sqlOcurrencia, [
      String(descripcion).trim(),
      hora_alerta || null,
      hora_llegada || null,
      hora_repliegue || null,
      Number(id_lugar),
      Number(id_usuario),
      Number(id_modalidad),
      Number(id_modalidad),
      id_origen ? Number(id_origen) : 1,
      id_tipop ? Number(id_tipop) : null,
      id_modalidadp ? Number(id_modalidadp) : null,
      latitud_gps || 0,
      longitud_gps || 0,
      nombre_punto_gps || "",
      referencia || "",
   
      unidad_encargada || null,
      fechaReportePeru,
      fecha_evento,
      estadoOcurrencia || "PENDIENTE",
      grupo || null,
      turno || null,
    ]);

    const id_nueva_ocurrencia = resOcurrencia.insertId;

    // 2. INSERTAR DETALLE DE CÁMARAS
    if (id_camara) {
      const idsCam = Array.isArray(id_camara)
        ? id_camara
        : typeof id_camara === "string"
        ? id_camara.split(",")
        : [];
      const idsCamLimpios = [...new Set(idsCam.map((id) => parseInt(id, 10)).filter((id) => !Number.isNaN(id)))];
      if (idsCamLimpios.length > 0) {
        const valuesCamara = idsCamLimpios.map((camId) => [id_nueva_ocurrencia, camId]);
        await connection.query(
          "INSERT INTO detalle_camara_ocurrencia (id_ocurrencia, id_camara) VALUES ?",
          [valuesCamara]
        );
      }
    }

    // 3. INSERTAR PERSONAL DE APOYO
    if (id_personal_ids) {
      const idsPers = Array.isArray(id_personal_ids)
        ? id_personal_ids
        : typeof id_personal_ids === "string"
        ? id_personal_ids.split(",")
        : [];
      const idsPersLimpios = [...new Set(idsPers.map((id) => parseInt(id, 10)).filter((id) => !Number.isNaN(id)))];
      if (idsPersLimpios.length > 0) {
        const valuesPersonal = idsPersLimpios.map((persId) => [id_nueva_ocurrencia, persId]);
        await connection.query(
          "INSERT INTO personal_ocurrencia (id_ocurrencia, id_persona) VALUES ?",
          [valuesPersonal]
        );
      }
    }

    // 4. INSERTAR VEHÍCULOS
    if (Array.isArray(vehiculos_detalle) && vehiculos_detalle.length > 0) {
      const valuesV = vehiculos_detalle.map((v) => [
        id_nueva_ocurrencia,
        v.id_tipo_vehiculo,
        v.id_unidad,
        v.tipo_asignacion,
        v.id_pnp || null,
      ]);
      await connection.query(
        "INSERT INTO ocurrencia_vehiculo_detalle (id_ocurrencia, id_tipo_vehiculo, id_unidad, tipo_asignacion, id_pnp) VALUES ?",
        [valuesV]
      );
    }

    // 5. INSERTAR DETALLE DE LLAMADA
    if (detalle_llamada && detalle_llamada.numero_telefono) {
      await connection.query(
        "INSERT INTO detalle_llamada_ocurrencia (id_ocurrencia, numero_telefono, nombre_informante) VALUES (?, ?, ?)",
        [
          id_nueva_ocurrencia,
          detalle_llamada.numero_telefono,
          detalle_llamada.nombre_informante || "---",
        ]
      );
    }

    // 6. INSERTAR AGRESORES
    if (Array.isArray(agresores_detalle) && agresores_detalle.length > 0) {
      const valuesAgresores = agresores_detalle.map((a) => [
        id_nueva_ocurrencia,
        a.nombre_agresor || "N.N.",
        a.id_tipo_vehiculo || null,
        a.placa_agresor || null,
      ]);
      await connection.query(
        "INSERT INTO detalle_agresores_ocurrencia (id_ocurrencia, nombre_agresor, id_tipo_vehiculo, placa_agresor) VALUES ?",
        [valuesAgresores]
      );
    }

    // 7. INSERTAR VÍCTIMAS
    if (Array.isArray(victimas_detalle) && victimas_detalle.length > 0) {
      const valuesVictimas = victimas_detalle.map((v) => [
        id_nueva_ocurrencia,
        v.nombre_victima || "N.N.",
        v.id_tipo_vehiculo || null,
        v.placa_victima || null,
        v.id_relacion_v || null,
      ]);
      await connection.query(
        "INSERT INTO detalle_victimas_ocurrencia (id_ocurrencia, nombre_victima, id_tipo_vehiculo, placa_victima, id_relacion_v) VALUES ?",
        [valuesVictimas]
      );
    }
if (Array.isArray(entidades_detalle) && entidades_detalle.length > 0) {
      const idsEntidadesLimpias = [
        ...new Set(
          entidades_detalle
            .map((e) => parseInt(e?.id_entidad ?? e, 10))
            .filter((id) => !Number.isNaN(id))
        ),
      ];

      if (idsEntidadesLimpias.length > 0) {
        const valuesEntidades = idsEntidadesLimpias.map((entId) => [
          id_nueva_ocurrencia,
          entId,
        ]);
        await connection.query(
          "INSERT INTO detalle_entidades_ocurrencia (id_ocurrencia, id_entidad) VALUES ?",
          [valuesEntidades]
        );
      }
    }
    // 8. FOTOS YA SUBIDAS A R2 (DENTRO DE LA TRANSACCIÓN) VS LEGACY
    const fotosYaSubidas = [];
    const fotosPendientesSubir = [];

    if (Array.isArray(fotos) && fotos.length > 0) {
      for (const f of fotos) {
        const posibleUrl =
          typeof f === "string"
            ? f
            : f?.url_imagen || (typeof f?.uri === "string" && f.uri.startsWith("http") ? f.uri : null);

        if (typeof posibleUrl === "string" && (posibleUrl.includes("r2.dev") || posibleUrl.startsWith("http"))) {
          const urlLimpiaParaBD = posibleUrl.split("?")[0];
          const publicIdExistente =
            PUBLIC_DOMAIN && urlLimpiaParaBD.includes(PUBLIC_DOMAIN)
              ? urlLimpiaParaBD.replace(`${PUBLIC_DOMAIN}/`, "")
              : null;
          fotosYaSubidas.push([id_nueva_ocurrencia, urlLimpiaParaBD, publicIdExistente]);
        } else {
          fotosPendientesSubir.push(f);
        }
      }

      if (fotosYaSubidas.length > 0) {
        await connection.query(
          "INSERT INTO foto_ocurrencia_registro (id_ocurrencia, url_imagen, public_id) VALUES ?",
          [fotosYaSubidas]
        );
      }
    }

    
    
    await connection.commit();
    ocurrenciasCacheVersion++;
    res.status(201).json({ success: true, id: id_nueva_ocurrencia });

    if (fotosPendientesSubir.length > 0) {
      procesarYSubirFotosSegundoPlano(
        id_nueva_ocurrencia,
        fotosPendientesSubir,
        db,
        id_modalidad,
        fecha_evento
      ).catch((err) => {
        console.error("🔴 Error crítico general en segundo plano de fotos:", err.message);
      });
    }
  } catch (error) {
    if (connection) {
      try {
        await connection.rollback();
      } catch (rbErr) {
        console.error("🔴 Error en rollback:", rbErr.message);
      }
    }
    console.error("🔴 ERROR EN REGISTRO:", error.message);
    if (!res.headersSent) {
      res.status(500).json({ success: false, error: "No se pudo registrar la ocurrencia." });
    }
  } finally {
    if (connection) connection.release();
  }
});

// ==========================================
// 2. ENDPOINT INDIVIDUAL DE SUBIDA DE FOTO ADJUNTA
// ==========================================
app.post("/ocurrencias/subir-foto-adjunta", upload.single("foto"), async (req, res) => {
  try {
    if (!req.file) {
      return res.status(400).json({ success: false, message: "No se envió ninguna foto." });
    }

    const { id_modalidad, fecha_evento } = req.body || {};
    let { anio, mes, dia } = obtenerFechaHoraPeru();

    if (fecha_evento && /^\d{4}-\d{2}-\d{2}$/.test(fecha_evento)) {
      [anio, mes, dia] = fecha_evento.split("-");
    }

    const timestamp = Date.now();
    const randomId = crypto.randomBytes(4).toString("hex");
    const carpetaModalidad = id_modalidad
      ? String(id_modalidad).replace(/[^a-zA-Z0-9_-]/g, "")
      : "sin_modalidad";
    const nombreArchivo = `ocurrencias/modalidad_${carpetaModalidad}/${anio}/${mes}/${dia}/foto_${timestamp}_${randomId}.jpg`;

    await r2Client.send(
      new PutObjectCommand({
        Bucket: BUCKET_NAME,
        Key: nombreArchivo,
        Body: req.file.buffer,
        ContentType: req.file.mimetype || "image/jpeg",
      })
    );

    return res.json({
      success: true,
      url_imagen: `${PUBLIC_DOMAIN}/${nombreArchivo}`,
      public_id: nombreArchivo,
    });
  } catch (error) {
    console.error("🔴 Error al subir foto adjunta:", error.message);
    return res.status(500).json({ success: false, error: "Error interno al subir la imagen." });
  } finally {
    if (req.file) req.file.buffer = null; // Libera RAM inmediatamente
  }
});
// ==========================================
// 3. FUNCIÓN EN SEGUNDO PLANO (PARA LEGACY BASE64)
// ==========================================
async function procesarYSubirFotosSegundoPlano(id_ocurrencia, fotos, dbPool, id_modalidad, fecha_evento) {
  if (!fotos || !Array.isArray(fotos) || fotos.length === 0) return;

  const registrosParaBD = [];
  let { anio, mes, dia } = obtenerFechaHoraPeru();

  if (fecha_evento && /^\d{4}-\d{2}-\d{2}$/.test(fecha_evento)) {
    const partes = fecha_evento.split("-");
    anio = partes[0];
    mes = partes[1];
    dia = partes[2];
  }

  const carpetaModalidad = id_modalidad
    ? String(id_modalidad).replace(/[^a-zA-Z0-9_-]/g, "")
    : "sin_modalidad";

  for (const [idx, f] of fotos.entries()) {
    try {
      let bufferOriginal = null;

      if (f && f.archivo_real) {
        if (typeof f.archivo_real.arrayBuffer === "function") {
          const arrayBuffer = await f.archivo_real.arrayBuffer();
          bufferOriginal = Buffer.from(arrayBuffer);
        } else if (Buffer.isBuffer(f.archivo_real)) {
          bufferOriginal = f.archivo_real;
        }
      } else {
        let base64Data = null;
        if (typeof f === "string") base64Data = f;
        else if (f && f.base64_data) base64Data = f.base64_data;
        else if (f && f.uri) base64Data = f.uri;
        else if (f && f.url_imagen) base64Data = f.url_imagen;

        if (!base64Data) continue;

        if (typeof base64Data === "string" && (base64Data.includes("r2.dev") || base64Data.startsWith("http"))) {
          const urlLimpiaParaBD = base64Data.split("?")[0];
          const publicIdExistente =
            PUBLIC_DOMAIN && urlLimpiaParaBD.includes(PUBLIC_DOMAIN)
              ? urlLimpiaParaBD.replace(`${PUBLIC_DOMAIN}/`, "")
              : null;

          registrosParaBD.push([id_ocurrencia, urlLimpiaParaBD, publicIdExistente]);
          continue;
        }

        const base64Clean = base64Data.replace(/^data:image\/\w+;base64,/, "");
        bufferOriginal = Buffer.from(base64Clean, "base64");
      }

      if (!bufferOriginal || bufferOriginal.length === 0) continue;

      const bufferOptimizado = await sharp(bufferOriginal)
        .rotate()
        .resize({ width: 1200, withoutEnlargement: true })
        .jpeg({ quality: 75 })
        .toBuffer();

      const timestamp = Date.now();
      const randomId = crypto.randomBytes(4).toString("hex");
      const nombreArchivo = `ocurrencias/modalidad_${carpetaModalidad}/${anio}/${mes}/${dia}/${id_ocurrencia}_${idx}_${timestamp}_${randomId}.jpg`;

      await r2Client.send(
        new PutObjectCommand({
          Bucket: BUCKET_NAME,
          Key: nombreArchivo,
          Body: bufferOptimizado,
          ContentType: "image/jpeg",
        })
      );

      const urlImagen = `${PUBLIC_DOMAIN}/${nombreArchivo}`;
      registrosParaBD.push([id_ocurrencia, urlImagen, nombreArchivo]);
    } catch (err) {
      console.error(`🔴 ERROR CRÍTICO EN FOTO [${idx}]:`, err.message);
    }
  }

  if (registrosParaBD.length > 0) {
    await dbPool.query(
      "INSERT INTO foto_ocurrencia_registro (id_ocurrencia, url_imagen, public_id) VALUES ?",
      [registrosParaBD]
    );
  }
}

app.post("/ocurrencias/registrar/modr2paraSEG", async (req, res) => {
  let connection;
  try {
    const {
      id_usuario,
      id_lugar,
      id_modalidad,
      id_origen,
      id_camara,
      id_tipop,
      id_modalidadp,
      descripcion,
      hora_alerta,
      hora_llegada,
      hora_repliegue,
      latitud_gps,
      longitud_gps,
      nombre_punto_gps,
      referencia,
      unidad_encargada,
      fecha_evento,
      grupo,
      turno,
      fotos,
      estadoOcurrencia,
      vehiculos_detalle,
      id_personal_ids,
      detalle_llamada,
      agresores_detalle,
      victimas_detalle,
      datos_importantes, // 👈 NUEVO: Recibe el objeto con los checkboxes y pertenece_muni
    } = req.body;

    connection = await db.getConnection();
    await connection.beginTransaction();

    const fechaActual = new Date();
    const formatoPeru = fechaActual.toLocaleString("en-US", { timeZone: "America/Lima", hour12: false });
    const fechaPeruObj = new Date(formatoPeru);

    const anio = fechaPeruObj.getFullYear();
    const mes = String(fechaPeruObj.getMonth() + 1).padStart(2, "0");
    const dia = String(fechaPeruObj.getDate()).padStart(2, "0");
    const hora = String(fechaPeruObj.getHours()).padStart(2, "0");
    const minuto = String(fechaPeruObj.getMinutes()).padStart(2, "0");
    const segundo = String(fechaPeruObj.getSeconds()).padStart(2, "0");

    const fechaReportePeru = `${anio}-${mes}-${dia} ${hora}:${minuto}:${segundo}`;

    // 1. INSERTAR OCURRENCIA PRINCIPAL
    const sqlOcurrencia = `INSERT INTO ocurrencia_registro (
            descripcion, hora_alerta, hora_llegada, hora_repliegue, 
            id_lugar, id_usuario, id_modalidad, id_modalidad_inicial, 
            id_origen, id_tipop, id_modalidadp, latitud_gps, longitud_gps, 
            nombre_punto_gps, referencia, unidad_encargada, 
            fecha_reporte, fecha_evento, estado, grupo, turno
        ) VALUES (?, ?, ?, ?, ?, ? ,?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`;

    const [resOcurrencia] = await connection.query(sqlOcurrencia, [
      descripcion,
      hora_alerta || null,
      hora_llegada || null,
      hora_repliegue || null,
      id_lugar,
      id_usuario,
      id_modalidad,
      id_modalidad,
      id_origen,
      id_tipop || null,
      id_modalidadp || null,
      latitud_gps || 0,
      longitud_gps || 0,
      nombre_punto_gps || "",
      referencia || "",
   unidad_encargada || null,
      fechaReportePeru,
      fecha_evento,
      estadoOcurrencia,
      grupo,
      turno || null
    ]);

    const id_nueva_ocurrencia = resOcurrencia.insertId;

    // 1.1. INSERTAR DATOS IMPORTANTES Y PERTENENCIA MUNICIPAL (NUEVO)
    if (datos_importantes) {
      await connection.query(
        `INSERT INTO detalle_datos_importantes_ocurrencia 
         (id_ocurrencia, por_orden_central, control_fv_sv, inyectable, curacion_topica, traslado_urgencia, pertenece_muni) 
         VALUES (?, ?, ?, ?, ?, ?, ?)`,
        [
          id_nueva_ocurrencia,
          datos_importantes.por_orden_central ? 1 : 0,
          datos_importantes.control_fv_sv ? 1 : 0,
          datos_importantes.inyectable ? 1 : 0,
          datos_importantes.curacion_topica ? 1 : 0,
          datos_importantes.traslado_urgencia ? 1 : 0,
          datos_importantes.pertenece_muni ? 1 : 0,
        ]
      );
    }

    // 2. INSERTAR DETALLE DE CÁMARAS
    if (id_camara) {
      let idsCam = Array.isArray(id_camara)
        ? id_camara
        : typeof id_camara === "string"
          ? id_camara.split(",")
          : [];
      const idsCamLimpios = idsCam.map((id) => parseInt(id)).filter((id) => !isNaN(id));
      if (idsCamLimpios.length > 0) {
        const valuesCamara = idsCamLimpios.map((camId) => [id_nueva_ocurrencia, camId]);
        await connection.query(
          "INSERT INTO detalle_camara_ocurrencia (id_ocurrencia, id_camara) VALUES ?",
          [valuesCamara]
        );
      }
    }

    // 3. INSERTAR PERSONAL DE APOYO
    if (id_personal_ids) {
      let idsPers = Array.isArray(id_personal_ids)
        ? id_personal_ids
        : typeof id_personal_ids === "string"
          ? id_personal_ids.split(",")
          : [];
      const idsPersLimpios = idsPers.map((id) => parseInt(id)).filter((id) => !isNaN(id));
      if (idsPersLimpios.length > 0) {
        const valuesPersonal = idsPersLimpios.map((persId) => [id_nueva_ocurrencia, persId]);
        await connection.query(
          "INSERT INTO personal_ocurrencia (id_ocurrencia, id_persona) VALUES ?",
          [valuesPersonal]
        );
      }
    }

    // 4. INSERTAR VEHÍCULOS
    if (vehiculos_detalle && vehiculos_detalle.length > 0) {
      const valuesV = vehiculos_detalle.map((v) => [
        id_nueva_ocurrencia,
        v.id_tipo_vehiculo,
        v.id_unidad,
        v.tipo_asignacion,
        v.id_pnp,
      ]);
      await connection.query(
        `INSERT INTO ocurrencia_vehiculo_detalle (id_ocurrencia, id_tipo_vehiculo, id_unidad, tipo_asignacion, id_pnp) VALUES ?`,
        [valuesV]
      );
    }

    // 5. INSERTAR DETALLE DE LLAMADA
    if (detalle_llamada && detalle_llamada.numero_telefono) {
      await connection.query(
        "INSERT INTO detalle_llamada_ocurrencia (id_ocurrencia, numero_telefono, nombre_informante) VALUES (?, ?, ?)",
        [
          id_nueva_ocurrencia,
          detalle_llamada.numero_telefono,
          detalle_llamada.nombre_informante || "---",
        ]
      );
    }

    // 6. INSERTAR AGRESORES
    if (agresores_detalle && Array.isArray(agresores_detalle) && agresores_detalle.length > 0) {
      const valuesAgresores = agresores_detalle.map((a) => [
        id_nueva_ocurrencia,
        a.nombre_agresor || "N.N.",
        a.id_tipo_vehiculo || null,
        a.placa_agresor || null,
      ]);
      await connection.query(
        "INSERT INTO detalle_agresores_ocurrencia (id_ocurrencia, nombre_agresor, id_tipo_vehiculo, placa_agresor) VALUES ?",
        [valuesAgresores]
      );
    }

    // 7. INSERTAR VÍCTIMAS
    if (victimas_detalle && Array.isArray(victimas_detalle) && victimas_detalle.length > 0) {
      const valuesVictimas = victimas_detalle.map((v) => [
        id_nueva_ocurrencia,
        v.nombre_victima || "N.N.",
        v.id_tipo_vehiculo || null,
        v.placa_victima || null,
        v.id_relacion_v || null,
      ]);
      await connection.query(
        "INSERT INTO detalle_victimas_ocurrencia (id_ocurrencia, nombre_victima, id_tipo_vehiculo, placa_victima, id_relacion_v) VALUES ?",
        [valuesVictimas]
      );
    }

  await connection.commit();
    ocurrenciasCacheVersion++;
    res.status(201).json({ success: true, id: id_nueva_ocurrencia });

    if (fotos && Array.isArray(fotos) && fotos.length > 0) {
      procesarYSubirFotosSegundoPlano(id_nueva_ocurrencia, fotos, db, id_modalidad).catch((err) => {
        console.error("🔴 Error crítico general en segundo plano de fotos:", err.message);
      });
    }
  } catch (error) {
    if (connection) await connection.rollback();
    console.error("🔴 ERROR:", error.message);
    if (!res.headersSent) {
      res.status(400).json({ success: false, error: error.message });
    }
  } finally {
    if (connection) connection.release();
  }
});
app.post("/ocurrencias/registrar/modr2para", async (req, res) => {
  let connection;
  try {
    const {
      id_usuario,
      id_lugar,
      id_modalidad,
      id_origen,
      id_camara,
      id_tipop,
      id_modalidadp,
      descripcion,
      hora_alerta,
      hora_llegada,
      hora_repliegue,
      latitud_gps,
      longitud_gps,
      nombre_punto_gps,
      referencia,
      unidad_encargada,
      fecha_evento,
      grupo,
      turno,
      fotos,
      estadoOcurrencia,
      vehiculos_detalle,
      id_personal_ids,
      detalle_llamada,
      agresores_detalle,
      victimas_detalle,
      datos_importantes,
    } = req.body || {};

    if (!id_usuario || !id_lugar || !id_modalidad || !descripcion || !fecha_evento) {
      return res.status(400).json({ success: false, error: "Faltan campos obligatorios." });
    }

    connection = await db.getConnection();
    await connection.beginTransaction();

    const { fechaHora: fechaReportePeru } = obtenerFechaHoraPeru();

    const sqlOcurrencia = `INSERT INTO ocurrencia_registro (
      descripcion, hora_alerta, hora_llegada, hora_repliegue, 
      id_lugar, id_usuario, id_modalidad, id_modalidad_inicial, 
      id_origen, id_tipop, id_modalidadp, latitud_gps, longitud_gps, 
      nombre_punto_gps, referencia, unidad_encargada, 
      fecha_reporte, fecha_evento, estado, grupo, turno
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`;

    const [resOcurrencia] = await connection.query(sqlOcurrencia, [
      String(descripcion).trim(),
      hora_alerta || null,
      hora_llegada || null,
      hora_repliegue || null,
      Number(id_lugar),
      Number(id_usuario),
      Number(id_modalidad),
      Number(id_modalidad),
      id_origen ? Number(id_origen) : 1,
      id_tipop || null,
      id_modalidadp || null,
      latitud_gps || 0,
      longitud_gps || 0,
      nombre_punto_gps || "",
      referencia || "",
   unidad_encargada || null,
      fechaReportePeru,
      fecha_evento,
      estadoOcurrencia || "PENDIENTE",
      grupo || null,
      turno || null,
    ]);

    const id_nueva_ocurrencia = resOcurrencia.insertId;

    if (datos_importantes) {
      await connection.query(
        `INSERT INTO detalle_datos_importantes_ocurrencia 
         (id_ocurrencia, por_orden_central, control_fv_sv, inyectable, curacion_topica, traslado_urgencia, pertenece_muni) 
         VALUES (?, ?, ?, ?, ?, ?, ?)`,
        [
          id_nueva_ocurrencia,
          datos_importantes.por_orden_central ? 1 : 0,
          datos_importantes.control_fv_sv ? 1 : 0,
          datos_importantes.inyectable ? 1 : 0,
          datos_importantes.curacion_topica ? 1 : 0,
          datos_importantes.traslado_urgencia ? 1 : 0,
          datos_importantes.pertenece_muni ? 1 : 0,
        ]
      );
    }

    if (id_camara) {
      const idsCam = Array.isArray(id_camara)
        ? id_camara
        : typeof id_camara === "string"
        ? id_camara.split(",")
        : [];
      const idsCamLimpios = [...new Set(idsCam.map((id) => parseInt(id, 10)).filter((id) => !Number.isNaN(id)))];
      if (idsCamLimpios.length > 0) {
        await connection.query(
          "INSERT INTO detalle_camara_ocurrencia (id_ocurrencia, id_camara) VALUES ?",
          [idsCamLimpios.map((camId) => [id_nueva_ocurrencia, camId])]
        );
      }
    }

    if (id_personal_ids) {
      const idsPers = Array.isArray(id_personal_ids)
        ? id_personal_ids
        : typeof id_personal_ids === "string"
        ? id_personal_ids.split(",")
        : [];
      const idsPersLimpios = [...new Set(idsPers.map((id) => parseInt(id, 10)).filter((id) => !Number.isNaN(id)))];
      if (idsPersLimpios.length > 0) {
        await connection.query(
          "INSERT INTO personal_ocurrencia (id_ocurrencia, id_persona) VALUES ?",
          [idsPersLimpios.map((persId) => [id_nueva_ocurrencia, persId])]
        );
      }
    }

    if (Array.isArray(vehiculos_detalle) && vehiculos_detalle.length > 0) {
      const valuesV = vehiculos_detalle.map((v) => [
        id_nueva_ocurrencia,
        v.id_tipo_vehiculo,
        v.id_unidad,
        v.tipo_asignacion,
        v.id_pnp || null,
      ]);
      await connection.query(
        "INSERT INTO ocurrencia_vehiculo_detalle (id_ocurrencia, id_tipo_vehiculo, id_unidad, tipo_asignacion, id_pnp) VALUES ?",
        [valuesV]
      );
    }

    if (detalle_llamada && detalle_llamada.numero_telefono) {
      await connection.query(
        "INSERT INTO detalle_llamada_ocurrencia (id_ocurrencia, numero_telefono, nombre_informante) VALUES (?, ?, ?)",
        [
          id_nueva_ocurrencia,
          detalle_llamada.numero_telefono,
          detalle_llamada.nombre_informante || "---",
        ]
      );
    }

    if (Array.isArray(agresores_detalle) && agresores_detalle.length > 0) {
      const valuesAgresores = agresores_detalle.map((a) => [
        id_nueva_ocurrencia,
        a.nombre_agresor || "N.N.",
        a.id_tipo_vehiculo || null,
        a.placa_agresor || null,
      ]);
      await connection.query(
        "INSERT INTO detalle_agresores_ocurrencia (id_ocurrencia, nombre_agresor, id_tipo_vehiculo, placa_agresor) VALUES ?",
        [valuesAgresores]
      );
    }

    // Batch insert en lugar de for + await
    if (Array.isArray(victimas_detalle) && victimas_detalle.length > 0) {
      const valuesVictimas = victimas_detalle.map((vic) => [
        id_nueva_ocurrencia,
        vic.nombre_victima || null,
        vic.placa_victima || null,
        vic.edad || null,
        vic.id_relacion_v || null,
      ]);
      await connection.query(
        "INSERT INTO detalle_victimas_ocurrencia (id_ocurrencia, nombre_victima, placa_victima, edad, id_relacion_v) VALUES ?",
        [valuesVictimas]
      );
    }

    const { fotosYaSubidas, fotosPendientesSubir } = clasificarFotosRegistro(id_nueva_ocurrencia, fotos);
    if (fotosYaSubidas.length > 0) {
      await connection.query(
        "INSERT INTO foto_ocurrencia_registro (id_ocurrencia, url_imagen, public_id) VALUES ?",
        [fotosYaSubidas]
      );
    }

await connection.commit();
    ocurrenciasCacheVersion++;
    res.status(201).json({ success: true, id: id_nueva_ocurrencia });

    if (fotosPendientesSubir.length > 0) {
      procesarYSubirFotosSegundoPlano(
        id_nueva_ocurrencia,
        fotosPendientesSubir,
        db,
        id_modalidad,
        fecha_evento
      ).catch((err) => {
        console.error("🔴 Error en segundo plano de fotos (modr2para):", err.message);
      });
    }
  } catch (error) {
    if (connection) {
      try {
        await connection.rollback();
      } catch (rbErr) {
        console.error("🔴 Error en rollback:", rbErr.message);
      }
    }
    console.error("🔴 ERROR EN modr2para:", error.message);
    if (!res.headersSent) {
      res.status(500).json({ success: false, error: "Error al registrar la ocurrencia." });
    }
  } finally {
    if (connection) connection.release();
  }
});




// --- 1. LOGIN (ACTUALIZADO SEGÚN TU IMAGEN) ---
app.post("/loginantes", async (req, res) => {
  try {
    const { usuario, contrasena } = req.body;

    // Unimos usuarios_sistema con la tabla persona para obtener el nombre real
    const sql = `
            SELECT 
                u.id_usuario as id, 
                u.usuario, 
                p.nombres, 
                p.apellido_paterno, 
                p.apellido_materno,
                r.nombre_rol as rol
            FROM usuarios_sistema u
            INNER JOIN persona p ON u.id_persona = p.id_persona
            LEFT JOIN sistema_roles r ON u.id_rol = r.id_rol
            WHERE u.usuario = ? AND u.contrasena = ? AND u.acceso_habilitado = 1
        `;

    const [results] = await db.query(sql, [usuario, contrasena]);

    if (results.length > 0) {
      // Ahora enviamos el objeto completo con nombres y apellidos
      res.json(results[0]);
    } else {
      res
        .status(401)
        .json({ message: "Credenciales incorrectas o acceso deshabilitado" });
    }
  } catch (err) {
    console.error("❌ Error en Login:", err);
    res.status(500).json({ message: "Error interno", error: err.message });
  }
});
// --- 3. REPORTAR para ingresr a ocurre_registro  ---
// 1. LISTAR (Con url_imagen corregido)
app.get("/ocurrencias", async (req, res) => {
  try {
    const sql = `
            SELECT o.id_ocurrencia AS id, o.descripcion, o.fecha_reporte AS fecha, o.referencia AS lugar,
                   m.nombre AS modalidad, f.foto AS url_foto,
                   CONCAT(p.nombres, ' ', p.apellido_paterno) AS registrado_por
            FROM ocurrencia_registro o
            LEFT JOIN cat_modalidad m ON o.id_modalidad = m.id
            LEFT JOIN usuarios_sistema u ON o.id_usuario = u.id_usuario
            LEFT JOIN persona p ON u.id_persona = p.id_persona
            LEFT JOIN (SELECT id_ocurrencia, MIN(url_imagen) as foto FROM foto_ocurrencia_registro GROUP BY id_ocurrencia) f 
            ON o.id_ocurrencia = f.id_ocurrencia
            ORDER BY o.fecha_reporte DESC`;
    const [results] = await db.query(sql);
    res.json(results);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// 2. para cmabiar la ontrseñaconst bcrypt = require('bcrypt');
const bcrypt = require("bcryptjs");
function clasificarFotosRegistro(id_ocurrencia, fotos) {
  const fotosYaSubidas = [];
  const fotosPendientesSubir = [];

  if (!Array.isArray(fotos) || fotos.length === 0) {
    return { fotosYaSubidas, fotosPendientesSubir };
  }

  for (const f of fotos) {
    const posibleUrl =
      typeof f === "string"
        ? f
        : f?.url_imagen || (typeof f?.uri === "string" && f.uri.startsWith("http") ? f.uri : null);

    if (typeof posibleUrl === "string" && (posibleUrl.includes("r2.dev") || posibleUrl.startsWith("http"))) {
      const urlLimpia = posibleUrl.split("?")[0];
      const publicId =
        PUBLIC_DOMAIN && urlLimpia.includes(PUBLIC_DOMAIN)
          ? urlLimpia.replace(`${PUBLIC_DOMAIN}/`, "")
          : null;
      fotosYaSubidas.push([id_ocurrencia, urlLimpia, publicId]);
    } else {
      fotosPendientesSubir.push(f);
    }
  }

  return { fotosYaSubidas, fotosPendientesSubir };
}
// --- LOGIN CON LOGS DE AUDITORÍA ---
app.post("/loginb", async (req, res) => {
  const { usuario, contrasena } = req.body;

  try {
    const [rows] = await db.query(
      "SELECT * FROM usuarios_sistema WHERE usuario = ?",
      [usuario],
    );
    if (rows.length === 0)
      return res.status(401).json({ message: "Usuario no existe" });

    const user = rows[0];
    const passBD = user.contrasena.toString().trim(); // Limpiamos espacios
    const claveRecibida = contrasena.toString();

    let esValida = false;

    // Verificamos si es un hash de Bcrypt (Empiezan con $2a$, $2b$ o $2y$)
    if (passBD.startsWith("$2")) {
      esValida = await bcrypt.compare(claveRecibida, passBD);
      console.log("Validación por Bcrypt:", esValida);
    } else {
      // Validación por texto plano (para usuarios antiguos)
      esValida = claveRecibida === passBD;
      console.log("Validación por texto plano:", esValida);
    }

    if (esValida) {
      res.json({
        id: user.id,
        nombres: user.nombres,
        usuario: user.usuario,
      });
    } else {
      res.status(401).json({ message: "Clave incorrecta" });
    }
  } catch (error) {
    console.error("Error en login:", error);
    res.status(500).json({ message: "Error interno del servidor" });
  }
});
app.post("/login", async (req, res) => {
  const { usuario, contrasena } = req.body;

  try {
    const sql = `
            SELECT 
                u.id_usuario as id, 
                u.usuario, 
                u.contrasena,
                u.acceso_habilitado,
                u.id_persona,
                u.id_rol, -- <--- 1. AGREGADO: Necesitamos el ID numérico
                p.nombres, 
                p.apellido_paterno, 
                p.apellido_materno,
                r.nombre_rol as rol
            FROM usuarios_sistema u
            INNER JOIN persona p ON u.id_persona = p.id_persona
            LEFT JOIN sistema_roles r ON u.id_rol = r.id_rol
            WHERE u.usuario = ?
        `;

    const [rows] = await db.query(sql, [usuario]);

    if (rows.length === 0) {
      return res.status(401).json({ message: "Credenciales incorrectas" });
    }

    const user = rows[0];

    if (user.acceso_habilitado !== 1) {
      return res
        .status(403)
        .json({ message: "El acceso ha sido deshabilitado" });
    }

    const passBD = user.contrasena.toString().trim();
    const claveRecibida = contrasena.toString();
    let esValida = false;
    let requiereMigracion = false;

    if (passBD.startsWith("$2")) {
      esValida = await bcrypt.compare(claveRecibida, passBD);
    } else {
      esValida = claveRecibida === passBD;
      requiereMigracion = esValida;
    }

    if (esValida) {
      if (requiereMigracion) {
        const nuevoHash = await bcrypt.hash(claveRecibida, 10);
        await db.query(
          "UPDATE usuarios_sistema SET contrasena = ? WHERE id_usuario = ?",
          [nuevoHash, user.id],
        );
      }

      delete user.contrasena;

      // 2. AGREGADO: Enviamos el id_rol explícitamente al frontend
      res.json({
        id: user.id,
        id_persona: user.id_persona,
        id_rol: user.id_rol, // <--- AHORA EL SIDEBAR LO VERÁ
        usuario: user.usuario,
        nombres: user.nombres,
        apellido_paterno: user.apellido_paterno,
        apellido_materno: user.apellido_materno,
        rol: user.rol,
        nombre_completo:
          `${user.nombres} ${user.apellido_paterno} ${user.apellido_materno}`.trim(),
      });
    } else {
      res.status(401).json({ message: "Credenciales incorrectas" });
    }
  } catch (error) {
    console.error("❌ Error en Login:", error);
    res.status(500).json({ message: "Error interno del servidor" });
  }
});
// --- CAMBIO DE CONTRASEÑA ---
app.put("/api/usuarios/cambiar-password", async (req, res) => {
  const { usuario, pass_actual, nueva_pass } = req.body;

  try {
    // 1. Buscamos al usuario para obtener su contraseña actual (hash o texto plano)
    const [rows] = await db.query(
      "SELECT contrasena FROM usuarios_sistema WHERE usuario = ?",
      [usuario],
    );

    if (rows.length === 0) {
      return res.status(404).json({ message: "Usuario no encontrado" });
    }

    const passBD = rows[0].contrasena.toString().trim();
    let esValida = false;

    // 2. Verificamos si la contraseña actual coincide
    if (passBD.startsWith("$2")) {
      esValida = await bcrypt.compare(pass_actual.toString(), passBD);
    } else {
      esValida = pass_actual.toString() === passBD;
    }

    if (!esValida) {
      console.log(
        `>>> Intento fallido de cambio para: ${usuario} (Clave actual incorrecta)`,
      );
      return res
        .status(401)
        .json({ message: "La contraseña actual es incorrecta" });
    }

    // 3. Si es válida, encriptamos la NUEVA y guardamos
    const nuevoHash = await bcrypt.hash(nueva_pass.toString(), 10);
    await db.query(
      "UPDATE usuarios_sistema SET contrasena = ? WHERE usuario = ?",
      [nuevoHash, usuario],
    );

    console.log(`>>> Password actualizada con éxito para: ${usuario}`);
    res.json({ message: "OK" });
  } catch (error) {
    console.error("Error en cambio de password:", error);
    res.status(500).json({ error: "Error interno del servidor" });
  }
});
// 2. INSERTAR (Validando FKs obligatorios)
app.post("/reportar-nuevo", async (req, res) => {
  const {
    id_usuario,
    id_modalidad,
    descripcion,
    direccion,
    latitud,
    longitud,
    foto,
  } = req.body;

  try {
    // 1. Guardar la ocurrencia (id_tipo_ocurrencia es 1 por defecto según tu SQL)
    const sqlOcurrencia = `INSERT INTO ocurrencia_registro (
    id_tipo_ocurrencia, descripcion, hora_alerta, hora_llegada, 
    hora_repliegue, id_lugar, id_usuario, id_modalidad, 
    latitud_gps, longitud_gps, nombre_punto_gps, referencia, 
    unidad_encargada, fecha_reporte, fecha_evento, estado, grupo, id_origen
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW(), ?, ?, ?, ?)`;
    const [result] = await connection.query(sqlOcurrencia, [
      id_tipo_ocurrencia,
      descripcion,
      hora_alerta,
      hora_llegada,
      hora_repliegue,
      id_lugar,
      id_usuario,
      id_modalidad,
      latitud_gps,
      longitud_gps,
      nombre_punto_gps,
      referencia,
      unidad_encargada,
      fecha_evento, // El campo que agregamos para ayer/hoy
      estado || 1,
      grupo,
      id_origen, // Este es el que causaba el error 500
    ]);
    const id_nueva_ocurrencia = result.insertId;

    // 2. Guardar la foto vinculada
    if (foto && id_nueva_ocurrencia) {
      const sqlFoto = `INSERT INTO foto_ocurrencia_registro (id_ocurrencia, url_imagen, fecha_subida) VALUES (?, ?, NOW())`;
      await db.query(sqlFoto, [id_nueva_ocurrencia, foto]);
    }

    res.json({ success: true });
  } catch (err) {
    console.error(err);
    res.status(500).json({ success: false, error: err.message });
  }
});
// 3. ELIMINAR
app.delete("/ocurrencia/:id", async (req, res) => {
  try {
    await db.query(
      "DELETE FROM foto_ocurrencia_registro WHERE id_ocurrencia = ?",
      [req.params.id],
    );
    await db.query("DELETE FROM ocurrencia_registro WHERE id_ocurrencia = ?", [
      req.params.id,
    ]);
    res.json({ success: true });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// --- 2. REPORTAR el primerop ---
app.post("/reportar", async (req, res) => {
  try {
    const {
      usuario_id,
      modalidad_id,
      descripcion,
      fotos,
      latitud,
      longitud,
      area,
      lugar,
    } = req.body;

    const sql1 = `INSERT INTO ocurrencias 
                      (usuario_id, modalidad_id, descripcion, latitud, longitud, area, lugar, fecha) 
                      VALUES (?, ?, ?, ?, ?, ?, ?, NOW())`;

    const [resultOcc] = await db.query(sql1, [
      usuario_id,
      modalidad_id,
      descripcion,
      latitud || 0,
      longitud || 0,
      area || "App",
      lugar || "Ubicación detectada",
    ]);

    const ocurrenciaId = resultOcc.insertId;

    if (fotos && Array.isArray(fotos) && fotos.length > 0) {
      const values = fotos.map((url) => [ocurrenciaId, url]);
      // Importante: mysql2 usa esta sintaxis para inserts múltiples
      await db.query(
        "INSERT INTO fotos_ocurrencia (ocurrencia_id, url_foto) VALUES ?",
        [values],
      );
    }

    res.json({ success: true, id: ocurrenciaId });
  } catch (err) {
    console.error("❌ Error en reporte:", err);
    res.status(500).json({ success: false, message: err.message });
  }
});

// --- 3. CATEGORÍAS ---
app.get("/categorias-full", async (req, res) => {
  try {
    const query = `
            SELECT 
                g.id AS gen_id, g.nombre AS gen_nombre, 
                e.id AS esp_id, e.nombre AS esp_nombre, 
                m.id AS mod_id, m.nombre AS mod_nombre 
            FROM cat_generica g 
            LEFT JOIN cat_especifica e ON g.id = e.generica_id 
            LEFT JOIN cat_modalidad m ON e.id = m.especifica_id 
            ORDER BY g.nombre, e.nombre, m.nombre`;

    const [results] = await db.query(query);
    res.json(results);
  } catch (err) {
    console.error("❌ Error en categorías:", err);
    res.status(500).json([]);
  }
});

// --- 4. LISTAR REPORTES ---
app.get("/reportes", async (req, res) => {
  try {
    const { usuario_id } = req.query;
    let query = `
            SELECT 
                o.*, 
                m.nombre as nombre_modalidad,
                GROUP_CONCAT(f.url_foto) as lista_fotos
            FROM ocurrencias o
            LEFT JOIN cat_modalidad m ON o.modalidad_id = m.id
            LEFT JOIN fotos_ocurrencia f ON o.id = f.ocurrencia_id
        `;

    const params = [];
    if (usuario_id) {
      query += " WHERE o.usuario_id = ?";
      params.push(usuario_id);
    }

    query += " GROUP BY o.id ORDER BY o.fecha DESC";

    const [results] = await db.query(query, params);

    const procesados = results.map((row) => ({
      ...row,
      fotos: row.lista_fotos ? row.lista_fotos.split(",") : [],
    }));

    res.json(procesados);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// --- actualizar ---
app.post("/actualizar-turno", async (req, res) => {
  try {
    const { id_persona, fecha, sigla_turno } = req.body;

    // 1. Buscamos el ID del turno (ej: 'M' -> id 1)
    const [turnos] = await db.query("SELECT id FROM turno WHERE sigla = ?", [
      sigla_turno,
    ]);

    if (turnos.length === 0) {
      return res
        .status(400)
        .json({ success: false, message: "Turno inválido" });
    }

    const id_turno = turnos[0].id;

    // 2. Insertamos o actualizamos (Esto activa tu trigger de auditoría)
    const sql = `
            INSERT INTO jornada_laboral (id_persona, id_turno, fecha_dia)
            VALUES (?, ?, ?)
            ON DUPLICATE KEY UPDATE id_turno = VALUES(id_turno)
        `;

    await db.query(sql, [id_persona, id_turno, fecha]);

    res.json({ success: true });
  } catch (err) {
    res.status(500).json({ success: false, message: err.message });
  }
});

// --- 5. CRUD PERSONA ---

// A. Obtener todas las personas (Listar)
// LISTAR PERSONAS (GET)
// Endpoint: GET /personas
// Endpoint: GET /personas
app.get("/personas", async (req, res) => {
  try {
    const { q, unidad, regimen } = req.query;
    let params = [];

    // Consulta base con INNER JOIN para traer el nombre de la unidad
    let sql = `
            SELECT 
                p.id_persona, p.nombres, p.apellido_paterno, p.apellido_materno, 
                p.documento_numero, p.regimen, p.estado_laboral, p.foto_perfil,
                uo.nombre_unidad, p.id_unidad
            FROM persona p
            INNER JOIN unidad_organica uo ON p.id_unidad = uo.id_unidad
            WHERE 1=1
        `;

    // Filtro por Régimen (si no es TODOS)
    if (regimen && regimen !== "TODOS") {
      sql += ` AND p.regimen = ?`;
      params.push(regimen);
    }

    // Filtro por Unidad Orgánica
    if (unidad) {
      sql += ` AND p.id_unidad = ?`;
      params.push(unidad);
    }

    // Búsqueda "Implacable" por términos independientes
    if (q) {
      const terms = q.trim().split(/\s+/);
      terms.forEach((term) => {
        sql += ` AND (p.nombres LIKE ? OR p.apellido_paterno LIKE ? OR p.apellido_materno LIKE ? OR p.documento_numero LIKE ?)`;
        const pattern = `%${term}%`;
        params.push(pattern, pattern, pattern, pattern);
      });
    }

    sql += ` ORDER BY p.apellido_paterno ASC`;

    const [results] = await db.query(sql, params);
    res.json(results);
  } catch (err) {
    console.error("Error en DB:", err);
    res.status(500).json({ message: "Error al obtener datos" });
  }
});

let personasCacheVersion = 1;

// ==========================================
// 1. UNIDADES ORGÁNICAS (CON CACHÉ 15 MIN)
// ==========================================
app.get("/unidades", async (req, res) => {
  try {
    const forceRefresh = req.query.refresh === "true";
    const rows = await obtenerConCache(
      "cat_unidades_org",
      async () => {
        const sql = `
          SELECT 
            uo.id_unidad,
            CONCAT(uo.nombre_unidad, ' (', s.siglasub, ')') AS nombre_unidad
          FROM unidad_organica AS uo 
          INNER JOIN subgerencia AS s ON s.id_subgerencia = uo.id_subgerencia
          ORDER BY uo.nombre_unidad ASC`;
        const [r] = await db.query(sql);
        return r;
      },
      CATALOGOS_TTL_MS,
      forceRefresh
    );
    res.json(rows);
  } catch (err) {
    console.error("Error al obtener unidades:", err);
    res.status(500).json({ error: err.message });
  }
});
// GET /personas
app.get("/personas1", async (req, res) => {
  try {
    const { q, unidad, regimen, estado, page = 1 } = req.query;
    const limit = 20;
    const offset = (Number(page) - 1) * limit;

    let params = [];
    let where = "WHERE 1=1"; // Base para añadir filtros dinámicos

    // 1. Construcción del WHERE dinámico
    if (q) {
      const terms = q.trim().split(/\s+/);
      terms.forEach((t) => {
        where += ` AND (p.nombres LIKE ? OR p.apellido_paterno LIKE ? OR p.apellido_materno LIKE ? OR p.documento_numero LIKE ?)`;
        const patt = `%${t}%`;
        params.push(patt, patt, patt, patt);
      });
    }

    if (regimen && regimen !== "TODOS") {
      where += ` AND p.regimen = ?`;
      params.push(regimen);
    }
    if (unidad) {
      where += ` AND p.id_unidad = ?`;
      params.push(unidad);
    }
    if (estado && estado !== "TODOS") {
      where += ` AND p.estado_laboral = ?`;
      params.push(estado);
    }

    // 2. CAMBIO CRÍTICO: Inyectar la variable 'where' en la consulta
    const sql = `SELECT p.*, uo.nombre_unidad 
                     FROM persona p 
                     INNER JOIN unidad_organica uo ON p.id_unidad = uo.id_unidad 
                     ${where} 
                     ORDER BY p.id_persona DESC LIMIT ? OFFSET ?`;

    // 3. Consulta de conteos (la mantenemos igual o podrías filtrarla también)
    const sqlCounts = `
            SELECT 
                (SELECT COUNT(*) FROM persona) as total,
                (SELECT COUNT(*) FROM persona WHERE estado_laboral = 'ACTIVO') as activos,
                (SELECT COUNT(*) FROM persona WHERE estado_laboral = 'INACTIVO') as inactivos,
                regimen, COUNT(*) as reg_total 
            FROM persona GROUP BY regimen`;

    // Ejecución con los parámetros en el orden correcto
    const [results] = await db.query(sql, [...params, limit, offset]);
    const [countsData] = await db.query(sqlCounts);

    res.json({
      data: results,
      counts: countsData,
      hasMore: results.length === limit,
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});
// GET /personastotal
app.get("/personastotalseg", async (req, res) => {
  try {
    const { q, unidad, regimen, estado, page = 1 } = req.query;
    const limit = 20;
    const offset = (Number(page) - 1) * limit;

    let params = [];
    let where = "WHERE 1=1";

    // 1. Filtros dinámicos
    if (q) {
      const terms = q.trim().split(/\s+/);
      terms.forEach((t) => {
        where += ` AND (p.nombres LIKE ? OR p.apellido_paterno LIKE ? OR p.apellido_materno LIKE ? OR p.documento_numero LIKE ?)`;
        const patt = `%${t}%`;
        params.push(patt, patt, patt, patt);
      });
    }

    if (regimen && regimen !== "TODOS") {
      where += ` AND p.regimen = ?`;
      params.push(regimen);
    }
    if (unidad) {
      where += ` AND p.id_unidad = ?`;
      params.push(unidad);
    }
    if (estado && estado !== "TODOS") {
      where += ` AND p.estado_laboral = ?`;
      params.push(estado);
    }

    // 2. Consulta SQL de personas (Se removió us.clave y se cambió a LEFT JOIN)
    const sql = `SELECT 
                    p.*, 
                    uo.nombre_unidad,
                    us.usuario,
                    sr.nombre_rol,
                    sr.descripcion as descripcion_rol
                 FROM persona p 
                 LEFT JOIN unidad_organica uo ON p.id_unidad = uo.id_unidad 
                 LEFT JOIN usuarios_sistema us ON p.id_persona = us.id_persona
                 LEFT JOIN sistema_roles sr ON us.id_rol = sr.id_rol
                 ${where} 
                 ORDER BY p.id_persona DESC 
                 LIMIT ? OFFSET ?`;

    // 3. Consulta de conteos basada en los filtros aplicados
    const sqlCounts = `
      SELECT 
        COUNT(*) as total,
        COUNT(CASE WHEN p.estado_laboral = 'ACTIVO' THEN 1 END) as activos,
        COUNT(CASE WHEN p.estado_laboral = 'INACTIVO' THEN 1 END) as inactivos
      FROM persona p
      ${where}`;

    // Ejecución paralela de consultas
    const [[results], [countsData]] = await Promise.all([
      db.query(sql, [...params, limit, offset]),
      db.query(sqlCounts, params),
    ]);

    const totalRecords = countsData[0]?.total || 0;

    res.json({
      data: results,
      counts: countsData[0] || { total: 0, activos: 0, inactivos: 0 },
      pagination: {
        currentPage: Number(page),
        limit,
        totalRecords,
        totalPages: Math.ceil(totalRecords / limit),
        hasMore: offset + results.length < totalRecords,
      },
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.get("/personastotal", async (req, res) => {
  try {
    const {
      q = "",
      unidad = "TODOS",
      regimen = "TODOS",
      estado = "TODOS",
      page = 1,
      export: isExport,
    } = req.query;

    const qLimpio = String(q).trim();
    const pageNum = Math.max(1, parseInt(page, 10) || 1);
    const limit = 20;
    const offset = (pageNum - 1) * limit;

    const buildQuery = () => {
      const params = [];
      let where = "WHERE 1=1";

      if (qLimpio !== "") {
        const terms = qLimpio.split(/\s+/).slice(0, 5);
        terms.forEach((t) => {
          where += ` AND (p.nombres LIKE ? OR p.apellido_paterno LIKE ? OR p.apellido_materno LIKE ? OR p.documento_numero LIKE ?)`;
          const patt = `%${t}%`;
          params.push(patt, patt, patt, patt);
        });
      }

      if (regimen && regimen !== "TODOS") {
        where += ` AND p.regimen = ?`;
        params.push(regimen);
      }

      if (unidad && unidad !== "TODOS") {
        where += ` AND p.id_unidad = ?`;
        params.push(unidad);
      }

      if (estado && estado !== "TODOS") {
        where += ` AND p.estado_laboral = ?`;
        params.push(estado);
      }

      return { where, params };
    };

    // Exportación Excel (sin caché, límite de seguridad para proteger RAM de 512MB)
    if (isExport === "true") {
      const { where, params } = buildQuery();
      const sqlExport = `
        SELECT 
          p.*, 
          uo.nombre_unidad,
          us.usuario,
          us.id_rol,
          sr.nombre_rol,
          sr.descripcion as descripcion_rol
        FROM persona p 
        LEFT JOIN unidad_organica uo ON p.id_unidad = uo.id_unidad 
        LEFT JOIN usuarios_sistema us ON p.id_persona = us.id_persona
        LEFT JOIN sistema_roles sr ON us.id_rol = sr.id_rol
        ${where} 
        ORDER BY p.apellido_paterno ASC
        LIMIT 5000`;

      const [exportResults] = await db.query(sqlExport, params);
      return res.json({ data: exportResults });
    }

    const fetchPaginado = async () => {
      const { where, params } = buildQuery();

      const sqlData = `
        SELECT 
          p.*, 
          uo.nombre_unidad,
          us.usuario,
          us.id_rol,
          sr.nombre_rol,
          sr.descripcion as descripcion_rol
        FROM persona p 
        LEFT JOIN unidad_organica uo ON p.id_unidad = uo.id_unidad 
        LEFT JOIN usuarios_sistema us ON p.id_persona = us.id_persona
        LEFT JOIN sistema_roles sr ON us.id_rol = sr.id_rol
        ${where} 
        ORDER BY p.id_persona DESC 
        LIMIT ? OFFSET ?`;

      const sqlCounts = `
        SELECT 
          COUNT(*) as total,
          COUNT(CASE WHEN p.estado_laboral = 'ACTIVO' THEN 1 END) as activos,
          COUNT(CASE WHEN p.estado_laboral = 'INACTIVO' THEN 1 END) as inactivos
        FROM persona p
        ${where}`;

      const [[results], [countsData]] = await Promise.all([
        db.query(sqlData, [...params, limit, offset]),
        db.query(sqlCounts, params),
      ]);

      const totalRecords = countsData[0]?.total || 0;

      return {
        data: results,
        counts: countsData[0] || { total: 0, activos: 0, inactivos: 0 },
        pagination: {
          currentPage: pageNum,
          limit,
          totalRecords,
          totalPages: Math.ceil(totalRecords / limit),
          hasMore: offset + results.length < totalRecords,
        },
      };
    };

    // Si no hay texto de búsqueda libre, cacheamos 60s para absorber picos de 500 usuarios
    // sin contaminar catalogosCache con búsquedas arbitrarias.
    if (qLimpio === "") {
      const cacheKey = `personas_v${personasCacheVersion}_${regimen}_${estado}_${unidad}_p${pageNum}`;
      const respuesta = await obtenerConCache(cacheKey, fetchPaginado, 60 * 1000);
      return res.json(respuesta);
    }

    const respuesta = await fetchPaginado();
    return res.json(respuesta);
  } catch (err) {
    console.error("Error en /personastotal:", err);
    res.status(500).json({ error: err.message });
  }
});

let pnpCacheVersion = 1;

// 1. LISTADO PNP CON CACHÉ (60s en consultas sin búsqueda libre) + LIMIT EN EXPORT
app.get("/pnptotal", async (req, res) => {
  try {
    const { q = "", grado = "TODOS", estado = "TODOS", page = 1, export: isExport } = req.query;
    const qLimpio = String(q).trim();
    const pageNum = Math.max(1, parseInt(page, 10) || 1);
    const limit = 20;
    const offset = (pageNum - 1) * limit;

    const buildWhere = () => {
      const params = [];
      let where = "WHERE 1=1";

      if (qLimpio !== "") {
        const terms = qLimpio.split(/\s+/).slice(0, 5);
        terms.forEach((t) => {
          where += " AND (p.nombres LIKE ? OR p.apellidos LIKE ? OR p.dni LIKE ?)";
          const patt = `%${t}%`;
          params.push(patt, patt, patt);
        });
      }

      if (grado && grado !== "TODOS") {
        where += " AND p.grado = ?";
        params.push(grado);
      }

      if (estado && estado !== "TODOS") {
        where += " AND p.estado = ?";
        params.push(Number(estado));
      }

      return { where, params };
    };

    if (isExport === "true") {
      const { where, params } = buildWhere();
      const sqlExport = `
        SELECT p.* 
        FROM cat_pnp p 
        ${where} 
        ORDER BY p.id_pnp DESC
        LIMIT 5000`;
      const [exportResults] = await db.query(sqlExport, params);
      return res.json({ data: exportResults });
    }

    const fetchPaginado = async () => {
      const { where, params } = buildWhere();

      const sqlData = `
        SELECT p.* 
        FROM cat_pnp p 
        ${where} 
        ORDER BY p.id_pnp DESC 
        LIMIT ? OFFSET ?`;

      const sqlCounts = `
        SELECT 
          COUNT(*) as total,
          COUNT(CASE WHEN p.estado = 1 THEN 1 END) as activos,
          COUNT(CASE WHEN p.estado = 0 THEN 1 END) as inactivos
        FROM cat_pnp p
        ${where}`;

      const [[results], [countsData]] = await Promise.all([
        db.query(sqlData, [...params, limit, offset]),
        db.query(sqlCounts, params),
      ]);

      const totalRecords = countsData[0]?.total || 0;

      return {
        data: results,
        counts: countsData[0] || { total: 0, activos: 0, inactivos: 0 },
        pagination: {
          currentPage: pageNum,
          limit,
          totalRecords,
          totalPages: Math.ceil(totalRecords / limit),
          hasMore: offset + results.length < totalRecords,
        },
      };
    };

    if (qLimpio === "") {
      const cacheKey = `pnp_v${pnpCacheVersion}_${grado}_${estado}_p${pageNum}`;
      const respuesta = await obtenerConCache(cacheKey, fetchPaginado, 60 * 1000);
      return res.json(respuesta);
    }

    const respuesta = await fetchPaginado();
    return res.json(respuesta);
  } catch (err) {
    console.error("Error en /pnptotal:", err);
    res.status(500).json({ error: err.message });
  }
});


app.put("/updatepnp/:id", async (req, res) => {
  try {
    const { id } = req.params;
    const { grado, nombres, apellidos, dni, estado } = req.body || {};

    if (!grado?.trim() || !nombres?.trim() || !apellidos?.trim() || !dni?.trim()) {
      return res.status(400).json({
        success: false,
        message: "Los campos grado, nombres, apellidos y dni son obligatorios",
      });
    }

    const dniLimpio = String(dni).trim();
    const [duplicado] = await db.query(
      "SELECT id_pnp FROM cat_pnp WHERE dni = ? AND id_pnp <> ? LIMIT 1",
      [dniLimpio, id]
    );

    if (duplicado.length > 0) {
      return res.status(409).json({
        success: false,
        code: "DNI_DUPLICADO",
        message: `El DNI ${dniLimpio} ya pertenece a otro efectivo PNP.`,
      });
    }

    const [result] = await db.query(
      `UPDATE cat_pnp 
       SET grado = ?, nombres = ?, apellidos = ?, dni = ?, estado = ?
       WHERE id_pnp = ?`,
      [
        grado.trim(),
        nombres.toUpperCase().trim(),
        apellidos.toUpperCase().trim(),
        dniLimpio,
        estado !== undefined && estado !== null ? Number(estado) : 1,
        id,
      ]
    );

    if (result.affectedRows === 0) {
      return res.status(404).json({
        success: false,
        message: "No se encontró ningún efectivo PNP con el ID proporcionado",
      });
    }

    pnpCacheVersion++;
    catalogosCache.delete("cat_pnp_activos");

    res.json({
      success: true,
      message: "Efectivo PNP actualizado correctamente",
    });
  } catch (err) {
    console.error("❌ Error al actualizar cat_pnp:", err);
    res.status(500).json({
      success: false,
      message: "Error interno del servidor",
      error: err.message,
    });
  }
});
// 1. Endpoint auxiliar para verificar DNI en tiempo real
app.get("/checkdnipnp/:dni", async (req, res) => {
  try {
    const dniLimpio = String(req.params.dni || "").trim();
    if (!dniLimpio) return res.json({ existe: false });
    const [rows] = await db.query(
      "SELECT id_pnp FROM cat_pnp WHERE dni = ? LIMIT 1",
      [dniLimpio]
    );
    res.json({ existe: rows.length > 0 });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// 2. Endpoint de Inserción con validación de DNI Duplicado
app.post("/insertpnp", async (req, res) => {
  try {
    const { grado, nombres, apellidos, dni, estado = 1 } = req.body || {};

    if (!grado?.trim() || !nombres?.trim() || !apellidos?.trim() || !dni?.trim()) {
      return res.status(400).json({
        success: false,
        message: "Los campos grado, nombres, apellidos y dni son obligatorios",
      });
    }

    const dniLimpio = String(dni).trim();
    const [existente] = await db.query(
      "SELECT id_pnp FROM cat_pnp WHERE dni = ? LIMIT 1",
      [dniLimpio]
    );

    if (existente.length > 0) {
      return res.status(409).json({
        success: false,
        code: "DNI_DUPLICADO",
        message: `El DNI ${dniLimpio} ya se encuentra registrado en el sistema.`,
      });
    }

    const [result] = await db.query(
      "INSERT INTO cat_pnp (grado, nombres, apellidos, dni, estado) VALUES (?, ?, ?, ?, ?)",
      [
        grado.trim(),
        nombres.toUpperCase().trim(),
        apellidos.toUpperCase().trim(),
        dniLimpio,
        Number(estado),
      ]
    );

    pnpCacheVersion++;
    catalogosCache.delete("cat_pnp_activos");

    res.status(201).json({
      success: true,
      message: "Efectivo PNP registrado correctamente",
      id: result.insertId,
    });
  } catch (err) {
    console.error("❌ Error al insertar en cat_pnp:", err);
    res.status(500).json({
      success: false,
      message: "Error interno del servidor",
      error: err.message,
    });
  }
});

// 1. Obtener Flota Municipal con paginación y búsqueda
app.get("/flotatotal", async (req, res) => {
  try {
    const {
      q = "",
      estado = "TODOS",
      id_tipo_vehiculo = "TODOS",
      page = 1,
      export: isExport,
    } = req.query;

    const qLimpio = String(q).trim();
    const pageNum = Math.max(1, parseInt(page, 10) || 1);
    const limit = 20;
    const offset = (pageNum - 1) * limit;

    const buildWhere = () => {
      const params = [];
      let where = "WHERE 1=1";

      if (qLimpio !== "") {
        const terms = qLimpio.split(/\s+/).slice(0, 5);
        terms.forEach((t) => {
          where +=
            " AND (f.placa LIKE ? OR f.numero_unidad LIKE ? OR f.marca LIKE ? OR f.modelo LIKE ?)";
          const patt = `%${t}%`;
          params.push(patt, patt, patt, patt);
        });
      }

      if (estado && estado !== "TODOS") {
        where += " AND f.estado = ?";
        params.push(Number(estado));
      }

      if (id_tipo_vehiculo && id_tipo_vehiculo !== "TODOS") {
        where += " AND f.id_tipo_vehiculo = ?";
        params.push(id_tipo_vehiculo);
      }

      return { where, params };
    };

    if (isExport === "true") {
      const { where, params } = buildWhere();
      const sqlExport = `
        SELECT f.*, tv.descripcion as tipo_vehiculo_nombre
        FROM sipcop_flota_municipal f
        LEFT JOIN tipo_vehiculo tv ON f.id_tipo_vehiculo = tv.id_tipo_vehiculo
        ${where}
        ORDER BY f.id_unidad DESC
        LIMIT 5000`;

      const [exportResults] = await db.query(sqlExport, params);
      return res.json({ data: exportResults });
    }

    const fetchPaginado = async () => {
      const { where, params } = buildWhere();

      const sqlData = `
        SELECT f.*, tv.descripcion as tipo_vehiculo_nombre
        FROM sipcop_flota_municipal f
        LEFT JOIN tipo_vehiculo tv ON f.id_tipo_vehiculo = tv.id_tipo_vehiculo
        ${where}
        ORDER BY f.id_unidad DESC
        LIMIT ? OFFSET ?`;

      const sqlCounts = `
        SELECT 
          COUNT(*) as total,
          COUNT(CASE WHEN f.estado = 1 THEN 1 END) as activos,
          COUNT(CASE WHEN f.estado = 0 THEN 1 END) as inactivos
        FROM sipcop_flota_municipal f
        ${where}`;

      const [[results], [countsData]] = await Promise.all([
        db.query(sqlData, [...params, limit, offset]),
        db.query(sqlCounts, params),
      ]);

      const totalRecords = countsData[0]?.total || 0;

      return {
        data: results,
        counts: countsData[0] || { total: 0, activos: 0, inactivos: 0 },
        pagination: {
          currentPage: pageNum,
          limit,
          totalRecords,
          totalPages: Math.ceil(totalRecords / limit),
          hasMore: offset + results.length < totalRecords,
        },
      };
    };

    if (qLimpio === "") {
      const cacheKey = `flota_v${flotaCacheVersion}_${estado}_${id_tipo_vehiculo}_p${pageNum}`;
      const respuesta = await obtenerConCache(cacheKey, fetchPaginado, 60 * 1000);
      return res.json(respuesta);
    }

    const respuesta = await fetchPaginado();
    return res.json(respuesta);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});
// 2. Verificar Placa Duplicada en tiempo real
app.get("/checkplacacop/:placa", async (req, res) => {
  try {
    const placaLimpia = String(req.params.placa || "").trim().toUpperCase();
    if (!placaLimpia) return res.json({ existe: false });
    const [rows] = await db.query(
      "SELECT id_unidad FROM sipcop_flota_municipal WHERE placa = ? LIMIT 1",
      [placaLimpia]
    );
    res.json({ existe: rows.length > 0 });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});
// Endpoint para actualizar una unidad por id_unidad
app.put("/updateflota/:id", async (req, res) => {
  try {
    const { id } = req.params;
    const {
      placa,
      id_tipo_vehiculo,
      numero_unidad,
      tipo_servicio,
      marca,
      modelo,
      año,
      estado,
    } = req.body || {};

    if (!placa?.trim()) {
      return res.status(400).json({ success: false, message: "La placa es obligatoria" });
    }

    const placaLimpia = String(placa).trim().toUpperCase();
    const [duplicado] = await db.query(
      "SELECT id_unidad FROM sipcop_flota_municipal WHERE placa = ? AND id_unidad <> ? LIMIT 1",
      [placaLimpia, id]
    );

    if (duplicado.length > 0) {
      return res.status(409).json({
        success: false,
        code: "PLACA_DUPLICADA",
        message: `La placa ${placaLimpia} ya pertenece a otra unidad.`,
      });
    }

    const [result] = await db.query(
      `UPDATE sipcop_flota_municipal 
       SET placa = ?, id_tipo_vehiculo = ?, numero_unidad = ?, tipo_servicio = ?, marca = ?, modelo = ?, año = ?, estado = ?
       WHERE id_unidad = ?`,
      [
        placaLimpia,
        id_tipo_vehiculo ? Number(id_tipo_vehiculo) : null,
        numero_unidad ? String(numero_unidad).trim() : null,
        tipo_servicio || "MUNICIPAL",
        marca ? String(marca).trim().toUpperCase() : null,
        modelo ? String(modelo).trim().toUpperCase() : null,
        año || null,
        estado !== undefined && estado !== null ? Number(estado) : 1,
        id,
      ]
    );

    if (result.affectedRows === 0) {
      return res.status(404).json({ success: false, message: "Unidad no encontrada" });
    }

    invalidarCacheFlota();
    res.json({ success: true, message: "Unidad actualizada correctamente" });
  } catch (err) {
    res.status(500).json({ success: false, message: err.message });
  }
});
// 3. Insertar nueva unidad de flota con validación de Placa Duplicada
app.post("/insertflota", async (req, res) => {
  try {
    const {
      placa,
      id_tipo_vehiculo,
      numero_unidad,
      tipo_servicio,
      marca,
      modelo,
      año,
      estado = 1,
    } = req.body || {};

    if (!placa?.trim() || !id_tipo_vehiculo || !numero_unidad?.trim()) {
      return res.status(400).json({
        success: false,
        message: "Placa, tipo de vehículo y número de unidad son obligatorios",
      });
    }

    const placaLimpia = String(placa).trim().toUpperCase();
    const [existente] = await db.query(
      "SELECT id_unidad FROM sipcop_flota_municipal WHERE placa = ? LIMIT 1",
      [placaLimpia]
    );

    if (existente.length > 0) {
      return res.status(409).json({
        success: false,
        code: "PLACA_DUPLICADA",
        message: `La placa ${placaLimpia} ya está registrada en el sistema.`,
      });
    }

    const [result] = await db.query(
      `INSERT INTO sipcop_flota_municipal 
       (placa, id_tipo_vehiculo, numero_unidad, tipo_servicio, marca, modelo, año, estado) 
       VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
      [
        placaLimpia,
        Number(id_tipo_vehiculo),
        String(numero_unidad).trim(),
        tipo_servicio || "MUNICIPAL",
        marca ? String(marca).trim().toUpperCase() : null,
        modelo ? String(modelo).trim().toUpperCase() : null,
        año || null,
        Number(estado),
      ]
    );

    invalidarCacheFlota();

    res.status(201).json({
      success: true,
      message: "Vehículo registrado correctamente",
      id: result.insertId,
    });
  } catch (err) {
    res.status(500).json({ success: false, message: err.message });
  }
});
// Endpoint para obtener el listado de tipos de vehículo para los select/pickers
let flotaCacheVersion = 1;

function invalidarCacheFlota() {
  flotaCacheVersion++;
  for (const key of catalogosCache.keys()) {
    if (key.startsWith("cat_vehiculos_tipo_")) {
      catalogosCache.delete(key);
    }
  }
}

// 1. TIPOS DE VEHÍCULO CON CACHÉ (15 min)
app.get("/tiposvehiculo", async (req, res) => {
  try {
    const rows = await obtenerConCache("cat_tiposvehiculo_flota", async () => {
      const sql = `
        SELECT id_tipo_vehiculo, descripcion, modalidad 
        FROM tipo_vehiculo 
        ORDER BY descripcion ASC`;
      const [r] = await db.query(sql);
      return r;
    });
    res.json({ success: true, data: rows });
  } catch (err) {
    console.error("Error al obtener tipos de vehículo:", err);
    res.status(500).json({ success: false, error: err.message });
  }
});

// ==========================================
/// ==========================================
// 1. OBTENER CATÁLOGOS PARA EL FRONTEND
// ==========================================
let lugaresCacheVersion = 1;

function invalidarCacheLugares() {
  lugaresCacheVersion++;
  for (const key of catalogosCache.keys()) {
    if (
      key.startsWith("cat_lugares_") ||
      key.startsWith("cat_cuadras_") ||
      key.startsWith("cat_unif_") ||
      key.startsWith("lugarcecom_") ||
      key === "cat_lugar_catalogos" ||
      key === "mapa_completo_gis"
    ) {
      catalogosCache.delete(key);
    }
  }
}

// 1. CATÁLOGOS DE LUGARES CON CACHÉ (15 min)
app.get("/lugar-catalogos", async (req, res) => {
  try {
    const data = await obtenerConCache("cat_lugar_catalogos", async () => {
      const [[tiposLugar], [tiposVia], [vias], [cuadras]] = await Promise.all([
        db.query("SELECT id_tipo, nombre_tipo FROM tipos_lugar ORDER BY nombre_tipo ASC"),
        db.query("SELECT id_tipo_via, abreviatura FROM tipo_via WHERE estado = 1 ORDER BY abreviatura ASC"),
        db.query("SELECT id_via, id_tipo_via, nombre_via FROM via WHERE estado = 1 ORDER BY nombre_via ASC"),
        db.query("SELECT id_cuadra, numero_cuadra FROM cuadra ORDER BY numero_cuadra ASC"),
      ]);
      return { tiposLugar, tiposVia, vias, cuadras };
    });
    res.json(data);
  } catch (err) {
    console.error("❌ Error en /lugar-catalogos:", err);
    res.status(500).json({ error: err.message });
  }
});

// ==========================================
// 2. LISTADO DE LUGARES (PAGINACIÓN, FILTROS Y EXPORT)
// ==========================================
app.get("/lugarestotal", async (req, res) => {
  try {
    const {
      q = "",
      tipo = "TODOS",
      via = "TODOS",
      cuadra = "TODOS",
      estado = "TODOS",
      page = 1,
      export: isExport,
    } = req.query;

    const qLimpio = String(q).trim();
    const pageNum = Math.max(1, parseInt(page, 10) || 1);
    const limit = 20;
    const offset = (pageNum - 1) * limit;

    const buildWhere = () => {
      const params = [];
      let where = "WHERE 1=1";

      if (qLimpio !== "") {
        const terms = qLimpio.split(/\s+/).slice(0, 5);
        terms.forEach((t) => {
          where +=
            " AND (l.nombre_lugar LIKE ? OR l.unidad_encargada LIKE ? OR v.nombre_via LIKE ? OR c.numero_cuadra LIKE ?)";
          const patt = `%${t}%`;
          params.push(patt, patt, patt, patt);
        });
      }
      if (tipo && tipo !== "TODOS") {
        where += " AND l.id_tipo_lugar = ?";
        params.push(tipo);
      }
      if (via && via !== "TODOS") {
        where += " AND l.id_via = ?";
        params.push(via);
      }
      if (cuadra && cuadra !== "TODOS") {
        where += " AND l.id_cuadra = ?";
        params.push(cuadra);
      }
      if (estado && estado !== "TODOS") {
        where += " AND l.estado = ?";
        params.push(Number(estado));
      }

      return { where, params };
    };

    if (isExport === "true") {
      const { where, params } = buildWhere();
      const sqlExport = `
        SELECT 
          l.id_lugar, l.nombre_lugar, l.id_tipo_lugar, tl.nombre_tipo AS tipo_descripcion,
          l.id_via, v.id_tipo_via, v.nombre_via, l.id_cuadra, c.numero_cuadra,
          l.unidad_encargada, l.latitud, l.longitud, l.estado
        FROM lugar l
        LEFT JOIN tipos_lugar tl ON l.id_tipo_lugar = tl.id_tipo
        LEFT JOIN via v ON l.id_via = v.id_via
        LEFT JOIN cuadra c ON l.id_cuadra = c.id_cuadra
        ${where} 
        ORDER BY l.id_lugar DESC
        LIMIT 5000`;

      const [exportResults] = await db.query(sqlExport, params);
      return res.json({ data: exportResults });
    }

    const fetchPaginado = async () => {
      const { where, params } = buildWhere();

      const sqlData = `
        SELECT 
          l.id_lugar, l.nombre_lugar, l.id_tipo_lugar, tl.nombre_tipo AS tipo_descripcion,
          l.id_via, v.id_tipo_via, v.nombre_via, l.id_cuadra, c.numero_cuadra,
          l.unidad_encargada, l.latitud, l.longitud, l.estado
        FROM lugar l
        LEFT JOIN tipos_lugar tl ON l.id_tipo_lugar = tl.id_tipo
        LEFT JOIN via v ON l.id_via = v.id_via
        LEFT JOIN cuadra c ON l.id_cuadra = c.id_cuadra
        ${where} 
        ORDER BY l.id_lugar DESC 
        LIMIT ? OFFSET ?`;

      const sqlCounts = `
        SELECT 
          COUNT(*) as total,
          COUNT(CASE WHEN l.estado = 1 THEN 1 END) as activos,
          COUNT(CASE WHEN l.estado = 0 THEN 1 END) as inactivos
        FROM lugar l
        LEFT JOIN via v ON l.id_via = v.id_via
        LEFT JOIN cuadra c ON l.id_cuadra = c.id_cuadra
        ${where}`;

      const [[results], [countsData]] = await Promise.all([
        db.query(sqlData, [...params, limit, offset]),
        db.query(sqlCounts, params),
      ]);

      const totalRecords = countsData[0]?.total || 0;

      return {
        data: results,
        counts: countsData[0] || { total: 0, activos: 0, inactivos: 0 },
        pagination: {
          currentPage: pageNum,
          limit,
          totalRecords,
          totalPages: Math.ceil(totalRecords / limit),
          hasMore: offset + results.length < totalRecords,
        },
      };
    };

    if (qLimpio === "") {
      const cacheKey = `lugares_v${lugaresCacheVersion}_${tipo}_${via}_${cuadra}_${estado}_p${pageNum}`;
      const respuesta = await obtenerConCache(cacheKey, fetchPaginado, 60 * 1000);
      return res.json(respuesta);
    }

    const respuesta = await fetchPaginado();
    return res.json(respuesta);
  } catch (err) {
    console.error("❌ Error en /lugarestotal:", err);
    res.status(500).json({ error: err.message });
  }
});

// ==========================================
// 3. ACTUALIZAR REGISTRO EN LUGAR
// ==========================================
invalidarCacheLugares();
app.put("/updatelugar/:id", async (req, res) => {
  try {
    const { id } = req.params;
    const { nombre_lugar, id_tipo_lugar, id_via, id_cuadra, latitud, longitud, estado, unidad_encargada } = req.body;

    // 1. Quitamos id_cuadra de los campos estrictamente obligatorios
    if (id_tipo_lugar == null || id_via == null) {
      return res.status(400).json({
        success: false,
        message: "Los campos id_tipo_lugar y id_via son obligatorios",
      });
    }

    // 2. Sanitizar id_cuadra: si viene vacío, undefined o null, se convierte en null real
    const cuadraParam = (id_cuadra === "" || id_cuadra === undefined || id_cuadra === null) 
      ? null 
      : Number(id_cuadra);

    // 3. Validar duplicados solo si el usuario seleccionó una cuadra
    if (cuadraParam !== null) {
      const [existente] = await db.query(
        "SELECT id_lugar FROM lugar WHERE id_via = ? AND id_cuadra = ? AND id_lugar != ?",
        [id_via, cuadraParam, id]
      );

      if (existente.length > 0) {
        return res.status(409).json({
          success: false,
          code: "LUGAR_DUPLICADO",
          message: `No se puede actualizar. La Vía ID ${id_via} y Cuadra ID ${cuadraParam} ya pertenecen a otro lugar.`,
        });
      }
    }

    const lat = parseFloat(latitud) || 0;
    const lng = parseFloat(longitud) || 0;
    const point = `POINT(${lng} ${lat})`;

    const sql = `
      UPDATE lugar 
      SET 
        nombre_lugar = ?,
        id_tipo_lugar = ?, 
        id_via = ?, 
        id_cuadra = ?, 
        latitud = ?, 
        longitud = ?, 
        posicion_gps = ST_GeomFromText(?), 
        estado = ?, 
        unidad_encargada = ?
      WHERE id_lugar = ?
    `;

    const [result] = await db.query(sql, [
      nombre_lugar || null,
      Number(id_tipo_lugar),
      Number(id_via),
      cuadraParam, // <- Aquí se actualizará como NULL en la base de datos si se eligió la opción opcional
      lat,
      lng,
      point,
      estado !== undefined ? Number(estado) : 1,
      unidad_encargada ? String(unidad_encargada).toUpperCase().trim() : null,
      id,
    ]);

    if (result.affectedRows === 0) {
      return res.status(404).json({
        success: false,
        message: "No se encontró ningún lugar registrado con el ID proporcionado",
      });
    }

    res.json({
      success: true,
      message: "Lugar actualizado correctamente",
    });
  } catch (err) {
    console.error("❌ Error al actualizar lugar:", err);
    res.status(500).json({
      success: false,
      message: "Error interno del servidor",
      error: err.message,
    });
  }
});

// ==========================================
// 4. VERIFICAR DUPLICADO
// ==========================================
app.get("/checklugar/:id_via/:id_cuadra", async (req, res) => {
  try {
    const { id_via, id_cuadra } = req.params;
    const [rows] = await db.query(
      "SELECT id_lugar FROM lugar WHERE id_via = ? AND id_cuadra = ?",
      [id_via, id_cuadra]
    );
    res.json({ existe: rows.length > 0 });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ==========================================
// 5. INSERTAR REGISTRO EN LUGAR
// ==========================================

invalidarCacheLugares();
app.post("/insertlugar", async (req, res) => {
  try {
    const { nombre_lugar, id_tipo_lugar, id_via, id_cuadra, latitud, longitud, estado = 1, unidad_encargada } = req.body;

    // 1. Validamos solo los campos verdaderamente obligatorios
    if (id_tipo_lugar == null || id_via == null) {
      return res.status(400).json({
        success: false,
        message: "Los campos id_tipo_lugar y id_via son obligatorios",
      });
    }

    // 2. AQUÍ ESTÁ LA SOLUCIÓN: Si id_cuadra está vacío, llega como "" o undefined, lo convertimos en null
    const cuadraParam = (id_cuadra === "" || id_cuadra === undefined || id_cuadra === null) 
      ? null 
      : Number(id_cuadra);

    // 3. Validar duplicados solo si el usuario seleccionó una cuadra
    if (cuadraParam !== null) {
      const [existente] = await db.query(
        "SELECT id_lugar FROM lugar WHERE id_via = ? AND id_cuadra = ?",
        [id_via, cuadraParam]
      );

      if (existente.length > 0) {
        return res.status(409).json({
          success: false,
          code: "LUGAR_DUPLICADO",
          message: `El lugar con la Vía ID ${id_via} y Cuadra ID ${cuadraParam} ya se encuentra registrado.`,
        });
      }
    }

    const lat = parseFloat(latitud) || 0;
    const lng = parseFloat(longitud) || 0;
    const point = `POINT(${lng} ${lat})`;

    const sql = `
      INSERT INTO lugar 
      (nombre_lugar, id_tipo_lugar, id_via, id_cuadra, latitud, longitud, posicion_gps, estado, unidad_encargada) 
      VALUES (?, ?, ?, ?, ?, ?, ST_GeomFromText(?), ?, ?)
    `;

    const [result] = await db.query(sql, [
      nombre_lugar ? String(nombre_lugar).trim() : null,
      Number(id_tipo_lugar),
      Number(id_via),
      cuadraParam, // <- Aquí enviará NULL a la base de datos si se seleccionó la opción opcional
      lat,
      lng,
      point,
      Number(estado),
      unidad_encargada ? String(unidad_encargada).toUpperCase().trim() : "SERENAZGO",
    ]);

    res.status(201).json({
      success: true,
      message: "Lugar registrado correctamente",
      id: result.insertId,
    });
  } catch (err) {
    console.error("❌ Error al insertar en lugar:", err);
    res.status(500).json({
      success: false,
      message: "Error interno del servidor",
      error: err.message,
    });
  }
});
// ==========================================
// 5. INSERTAR VIA
let viasCacheVersion = 1;

function invalidarCacheVias() {
  viasCacheVersion++;
  for (const key of catalogosCache.keys()) {
    if (key.startsWith("cat_vias_") || key === "cat_lugar_vias") {
      catalogosCache.delete(key);
    }
  }
}

// 1. CATÁLOGOS LUGAR-VÍAS CON CACHÉ (15 min)
app.get("/lugar-vias", async (req, res) => {
  try {
    const data = await obtenerConCache("cat_lugar_vias", async () => {
      const [[tiposVia], [distritos]] = await Promise.all([
        db.query("SELECT id_tipo_via, abreviatura, descripcion FROM tipo_via ORDER BY abreviatura ASC"),
        db.query("SELECT id_distrito, nombre_distrito FROM distrito WHERE estado = 1 ORDER BY nombre_distrito ASC"),
      ]);
      return { success: true, tiposVia, distritos };
    });
    res.json(data);
  } catch (err) {
    console.error("❌ Error al obtener catálogos:", err);
    res.status(500).json({ success: false, error: err.message });
  }
});

// Listado total con Paginación, Filtros y JOINs correctos
app.get("/viastotal", async (req, res) => {
  try {
    const {
      q = "",
      tipo_via = "TODOS",
      estado = "TODOS",
      page = 1,
      export: isExport,
    } = req.query;

    const qLimpio = String(q).trim();
    const pageNum = Math.max(1, parseInt(page, 10) || 1);
    const limit = 20;
    const offset = (pageNum - 1) * limit;

    const buildWhere = () => {
      const whereClauses = [];
      const queryParams = [];

      if (qLimpio !== "") {
        whereClauses.push("v.nombre_via LIKE ?");
        queryParams.push(`%${qLimpio}%`);
      }
      if (tipo_via !== "TODOS") {
        whereClauses.push("v.id_tipo_via = ?");
        queryParams.push(Number(tipo_via));
      }
      if (estado !== "TODOS") {
        whereClauses.push("v.estado = ?");
        queryParams.push(Number(estado));
      }

      return {
        whereString: whereClauses.length > 0 ? `WHERE ${whereClauses.join(" AND ")}` : "",
        queryParams,
      };
    };

    if (isExport === "true") {
      const { whereString, queryParams } = buildWhere();
      const [rows] = await db.query(
        `SELECT v.*, tv.abreviatura, tv.descripcion AS nombre_tipo_via, d.nombre_distrito
         FROM via v
         LEFT JOIN tipo_via tv ON v.id_tipo_via = tv.id_tipo_via
         LEFT JOIN distrito d ON v.id_distrito = d.id_distrito
         ${whereString}
         ORDER BY v.id_via DESC
         LIMIT 5000`,
        queryParams
      );
      return res.json({ success: true, data: rows });
    }

    const fetchPaginado = async () => {
      const { whereString, queryParams } = buildWhere();

      const [[countsResult], [rows]] = await Promise.all([
        db.query(`
          SELECT 
            COUNT(*) as total,
            SUM(CASE WHEN estado = 1 THEN 1 ELSE 0 END) as activos,
            SUM(CASE WHEN estado = 0 THEN 1 ELSE 0 END) as inactivos
          FROM via
        `),
        db.query(
          `SELECT v.*, tv.abreviatura, tv.descripcion AS nombre_tipo_via, d.nombre_distrito
           FROM via v
           LEFT JOIN tipo_via tv ON v.id_tipo_via = tv.id_tipo_via
           LEFT JOIN distrito d ON v.id_distrito = d.id_distrito
           ${whereString}
           ORDER BY v.id_via DESC
           LIMIT ? OFFSET ?`,
          [...queryParams, limit, offset]
        ),
      ]);

      return {
        success: true,
        counts: countsResult[0] || { total: 0, activos: 0, inactivos: 0 },
        data: rows,
        pagination: {
          hasMore: rows.length === limit,
          page: pageNum,
        },
      };
    };

    if (qLimpio === "") {
      const cacheKey = `vias_v${viasCacheVersion}_${tipo_via}_${estado}_p${pageNum}`;
      const respuesta = await obtenerConCache(cacheKey, fetchPaginado, 60 * 1000);
      return res.json(respuesta);
    }

    const respuesta = await fetchPaginado();
    return res.json(respuesta);
  } catch (err) {
    console.error("❌ Error al listar /viastotal:", err);
    res.status(500).json({ success: false, message: "Error interno del servidor", error: err.message });
  }
});

invalidarCacheVias();
// Insertar Vía
app.post("/insertvia", async (req, res) => {
  try {
    const { id_distrito, estado = 1, nombre_via, id_tipo_via } = req.body;

    if (!nombre_via || id_tipo_via == null || id_distrito == null) {
      return res.status(400).json({
        success: false,
        message: "Distrito, Nombre de vía y Tipo de vía son obligatorios",
      });
    }

    const nombreViaClean = String(nombre_via).toUpperCase().trim();
    const tipoViaParam = Number(id_tipo_via);
    const distritoParam = Number(id_distrito);

    const [existente] = await db.query(
      "SELECT id_via FROM via WHERE UPPER(TRIM(nombre_via)) = ? AND id_tipo_via = ? AND id_distrito = ?",
      [nombreViaClean, tipoViaParam, distritoParam]
    );

    if (existente.length > 0) {
      return res.status(409).json({
        success: false,
        code: "VIA_DUPLICADA",
        message: `La vía "${nombreViaClean}" ya se encuentra registrada para este tipo en el distrito seleccionado.`,
      });
    }

    const sql = `
      INSERT INTO via (id_distrito, estado, nombre_via, id_tipo_via) 
      VALUES (?, ?, ?, ?)
    `;

    const [result] = await db.query(sql, [
      distritoParam,
      Number(estado),
      nombreViaClean,
      tipoViaParam,
    ]);

    res.status(201).json({
      success: true,
      message: "Vía registrada correctamente",
      id: result.insertId,
    });
  } catch (err) {
    console.error("❌ Error al insertar en via:", err);
    res.status(500).json({
      success: false,
      message: "Error interno del servidor",
      error: err.message,
    });
  }
});
invalidarCacheVias();
// Actualizar Vía
app.put("/updatevia/:id", async (req, res) => {
  try {
    const { id } = req.params;
    const { id_distrito, estado, nombre_via, id_tipo_via } = req.body;

    if (!nombre_via || id_tipo_via == null || id_distrito == null) {
      return res.status(400).json({
        success: false,
        message: "Distrito, Nombre de vía y Tipo de vía son obligatorios",
      });
    }

    const nombreViaClean = String(nombre_via).toUpperCase().trim();
    const tipoViaParam = Number(id_tipo_via);
    const distritoParam = Number(id_distrito);

    const [existente] = await db.query(
      "SELECT id_via FROM via WHERE UPPER(TRIM(nombre_via)) = ? AND id_tipo_via = ? AND id_distrito = ? AND id_via != ?",
      [nombreViaClean, tipoViaParam, distritoParam, id]
    );

    if (existente.length > 0) {
      return res.status(409).json({
        success: false,
        code: "VIA_DUPLICADA",
        message: `No se puede actualizar. La vía "${nombreViaClean}" ya pertenece a otro registro en este distrito.`,
      });
    }

    const sql = `
      UPDATE via 
      SET 
        id_distrito = ?,
        estado = ?, 
        nombre_via = ?, 
        id_tipo_via = ?
      WHERE id_via = ?
    `;

    const [result] = await db.query(sql, [
      distritoParam,
      estado !== undefined ? Number(estado) : 1,
      nombreViaClean,
      tipoViaParam,
      id,
    ]);

    if (result.affectedRows === 0) {
      return res.status(404).json({
        success: false,
        message: "No se encontró ninguna vía registrada con el ID proporcionado",
      });
    }

    res.json({
      success: true,
      message: "Vía actualizada correctamente",
    });
  } catch (err) {
    console.error("❌ Error al actualizar via:", err);
    res.status(500).json({
      success: false,
      message: "Error interno del servidor",
      error: err.message,
    });
  }
});

app.put("/admin/reset-passwordseg/:id_persona", async (req, res) => {
  try {
    const { id_persona } = req.params;
    const { nuevaClave } = req.body;

    if (!nuevaClave || nuevaClave.trim().length < 4) {
      return res.status(400).json({ error: "La contraseña debe tener al menos 4 caracteres" });
    }

    // Si usas bcrypt (recomendado):
    // const hash = await bcrypt.hash(nuevaClave, 10);
    // const [result] = await db.query("UPDATE usuarios_sistema SET clave = ? WHERE id_persona = ?", [hash, id_persona]);

    const [result] = await db.query(
      "UPDATE usuarios_sistema SET contrasena = ? WHERE id_persona = ?",
      [nuevaClave, id_persona]
    );

    if (result.affectedRows === 0) {
      return res.status(404).json({ error: "El usuario no tiene una cuenta de sistema vinculada." });
    }

    res.json({ message: "Contraseña restablecida con éxito por el administrador" });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});
app.put("/admin/reset-password/:id_persona", async (req, res) => {
  try {
    const { id_persona } = req.params;
    const { id_rol, nuevaClave, contrasena, acceso_habilitado } = req.body || {};

    const passwordInput = nuevaClave || contrasena;
    const tieneNuevaClave = passwordInput && String(passwordInput).trim().length > 0;

    if (tieneNuevaClave && String(passwordInput).trim().length < 4) {
      return res.status(400).json({ error: "La contraseña debe tener al menos 4 caracteres." });
    }

    const updates = [];
    const values = [];

    if (tieneNuevaClave) {
      const hash = await bcrypt.hash(String(passwordInput).trim(), 10);
      updates.push("contrasena = ?");
      values.push(hash);
    }

    if (id_rol !== undefined && id_rol !== null && id_rol !== "") {
      updates.push("id_rol = ?");
      values.push(Number(id_rol));
    }

    if (acceso_habilitado !== undefined && acceso_habilitado !== null) {
      updates.push("acceso_habilitado = ?");
      values.push(Number(acceso_habilitado));
    }

    if (updates.length === 0) {
      return res.status(400).json({ error: "No se envió ningún dato para actualizar." });
    }

    values.push(id_persona);

    const query = `UPDATE usuarios_sistema SET ${updates.join(", ")} WHERE id_persona = ?`;
    const [result] = await db.query(query, values);

    if (result.affectedRows === 0) {
      return res.status(404).json({ error: "El usuario no tiene una cuenta de sistema vinculada." });
    }

    personasCacheVersion++;
    res.json({ message: "Datos actualizados con éxito." });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});
// jalarroles
// Obtener todos los roles disponibles
app.get("/admin/roles", async (req, res) => {
  try {
    const forceRefresh = req.query.refresh === "true";
    const roles = await obtenerConCache(
      "cat_admin_roles",
      async () => {
        const [r] = await db.query(
          "SELECT id_rol, nombre_rol, descripcion FROM sistema_roles ORDER BY nombre_rol ASC"
        );
        return r;
      },
      CATALOGOS_TTL_MS,
      forceRefresh
    );
    res.json(roles);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});
// RUTA: LISTADO CON PAGINACIÓN POR HOJAS
app.get("/personas3", async (req, res) => {
  try {
    const { q, unidad, regimen, estado, page = 1 } = req.query;
    const limit = 15; // Cantidad fija por hoja
    const offset = (parseInt(page) - 1) * limit;

    let params = [];
    let where = "WHERE 1=1";

    if (q) {
      const terms = q.trim().split(/\s+/);
      terms.forEach((t) => {
        where += ` AND (p.nombres LIKE ? OR p.apellido_paterno LIKE ? OR p.documento_numero LIKE ?)`;
        const patt = `%${t}%`;
        params.push(patt, patt, patt);
      });
    }

    // Filtros adicionales
    if (regimen && regimen !== "TODOS") {
      where += ` AND p.regimen = ?`;
      params.push(regimen);
    }
    if (unidad) {
      where += ` AND p.id_unidad = ?`;
      params.push(unidad);
    }
    if (estado && estado !== "TODOS") {
      where += ` AND p.estado_laboral = ?`;
      params.push(estado);
    }

    const sql = `SELECT p.*, uo.nombre_unidad FROM persona p 
                     INNER JOIN unidad_organica uo ON p.id_unidad = uo.id_unidad 
                     ${where} ORDER BY p.apellido_paterno ASC LIMIT ? OFFSET ?`;

    const [results] = await db.query(sql, [...params, limit, offset]);

    // Calcular total de páginas
    const [countRes] = await db.query(
      `SELECT COUNT(*) as total FROM persona p ${where}`,
      params,
    );
    const totalPages = Math.ceil(countRes[0].total / limit);

    res.json({
      data: results,
      totalPages,
      currentPage: parseInt(page),
      totalItems: countRes[0].total,
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// B. Insertar nueva persona
app.post("/insertpersonas", async (req, res) => {
  try {
    const {
      nombres,
      apellido_paterno,
      apellido_materno,
      documento_numero,
      id_unidad,
      id_superior = null,
      id_grupo = null,
      foto_perfil = null,
    } = req.body || {};

    if (!nombres?.trim() || !apellido_paterno?.trim() || !documento_numero?.trim()) {
      return res.status(400).json({
        success: false,
        message: "Nombres, apellido paterno y documento son obligatorios.",
      });
    }

    const dniLimpio = String(documento_numero).trim();
    const unidadFinal =
      id_unidad !== undefined && id_unidad !== null && String(id_unidad).trim() !== ""
        ? Number(id_unidad)
        : 26;

    if (Number.isNaN(unidadFinal)) {
      return res.status(400).json({
        success: false,
        message: "Unidad orgánica inválida.",
      });
    }

    const [existente] = await db.query(
      "SELECT id_persona FROM persona WHERE documento_numero = ? LIMIT 1",
      [dniLimpio]
    );
    if (existente.length > 0) {
      return res.status(409).json({
        success: false,
        message: "El DNI ya se encuentra registrado en el sistema.",
      });
    }

    const sql = `
      INSERT INTO persona 
      (nombres, apellido_paterno, apellido_materno, documento_numero, 
       id_unidad, id_superior, id_grupo, foto_perfil) 
      VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    `;

    const [result] = await db.query(sql, [
      nombres.toUpperCase().trim(),
      apellido_paterno.toUpperCase().trim(),
      apellido_materno ? apellido_materno.toUpperCase().trim() : "",
      dniLimpio,
      unidadFinal,
      id_superior,
      id_grupo,
      foto_perfil,
    ]);

    personasCacheVersion++;

    res.status(201).json({
      success: true,
      message: "Personal registrado correctamente",
      id: result.insertId,
    });
  } catch (err) {
    console.error("❌ Error al insertar persona:", err);
    res.status(500).json({
      success: false,
      message: "Error interno del servidor",
      error: err.message,
    });
  }
});



// C. Actualizar estado (Para el componente Switch / Slicer)
app.get("/personas/check/:dni", async (req, res) => {
  const [rows] = await db.query(
    "SELECT COUNT(*) as count FROM persona WHERE documento_numero = ?",
    [req.params.dni],
  );
  res.json({ exists: rows[0].count > 0 });
});

// EDITAR PERSONA (PUT)

app.put("/updatepersonaseg/:id", async (req, res) => {
  let connection;
  try {
    const { id } = req.params;
    const {
      nombres,
      apellido_paterno,
      apellido_materno,
      documento_numero,
      estado_laboral,
      id_unidad,
      id_grupo,
      regimen,
      celular,
      foto_perfil_base64,
    } = req.body;

    // 1. VALIDACIÓN DE DNI DUPLICADO
    // Buscamos si existe otra persona con ese DNI que NO sea el usuario actual
    const [existing] = await db.query(
      "SELECT id_persona FROM persona WHERE documento_numero = ? AND id_persona <> ?",
      [documento_numero, id],
    );

    if (existing.length > 0) {
      return res.status(400).json({
        success: false,
        message: "El DNI ya está registrado por otro trabajador.",
      });
    }

    connection = await db.getConnection();
    await connection.beginTransaction();

    // Manejo de Foto (Cloudinary)
    let final_foto_url = req.body.foto_perfil;
    if (foto_perfil_base64 && foto_perfil_base64.includes("base64")) {
      const uploadRes = await cloudinary.uploader.upload(foto_perfil_base64, {
        upload_preset: "renderizado",
      });
      final_foto_url = uploadRes.secure_url;
    }

    // UPDATE Principal
    const sqlUpdate = `
            UPDATE persona SET 
                nombres = ?, apellido_paterno = ?, apellido_materno = ?, 
                documento_numero = ?, estado_laboral = ?, id_unidad = ?, 
                id_grupo = ?, regimen = ?, celular = ?, foto_perfil = ?
            WHERE id_persona = ?
        `;
    await connection.query(sqlUpdate, [
      nombres?.toUpperCase().trim(),
      apellido_paterno?.toUpperCase().trim(),
      apellido_materno?.toUpperCase().trim(),
      documento_numero,
      estado_laboral,
      id_unidad,
      id_grupo,
      regimen,
      celular,
      final_foto_url,
      id,
    ]);

    // CONSULTA SOLICITADA: Obtener el nombre de la unidad vinculada
    const [rows] = await connection.query(
      `SELECT u.nombre_unidad 
             FROM persona as p 
             INNER JOIN unidad_organica as u ON p.id_unidad = u.id_unidad 
             WHERE p.id_persona = ?`,
      [id],
    );

    await connection.commit();

    res.json({
      success: true,
      nombre_unidad: rows[0]?.nombre_unidad,
      foto_url: final_foto_url,
    });
  } catch (error) {
    if (connection) await connection.rollback();
    res.status(500).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});
app.put("/updatepersona/:id", async (req, res) => {
  let connection;
  let keySubidaR2 = null;

  try {
    const { id } = req.params;
    const {
      nombres,
      apellido_paterno,
      apellido_materno,
      documento_numero,
      estado_laboral,
      id_unidad,
      id_grupo,
      regimen,
      celular,
      foto_perfil_base64,
      correo,
      genero,
    } = req.body || {};

    if (!nombres?.trim() || !apellido_paterno?.trim() || !documento_numero?.trim()) {
      return res.status(400).json({
        success: false,
        message: "Nombres, apellido paterno y DNI son obligatorios.",
      });
    }

    // 1. Validar DNI duplicado
    const [existing] = await db.query(
      "SELECT id_persona FROM persona WHERE documento_numero = ? AND id_persona <> ? LIMIT 1",
      [String(documento_numero).trim(), id]
    );

    if (existing.length > 0) {
      return res.status(400).json({
        success: false,
        message: "El DNI ya está registrado por otro trabajador.",
      });
    }

    // 2. Subir foto a R2 ANTES de abrir la conexión/transacción MySQL
    let final_foto_url = req.body?.foto_perfil || null;

    if (foto_perfil_base64 && typeof foto_perfil_base64 === "string" && foto_perfil_base64.includes("base64")) {
      const base64Clean = foto_perfil_base64.replace(/^data:image\/\w+;base64,/, "");
      const bufferOriginal = Buffer.from(base64Clean, "base64");

      const bufferOptimizado = await sharp(bufferOriginal)
        .rotate()
        .resize({ width: 1200, withoutEnlargement: true })
        .jpeg({ quality: 75 })
        .toBuffer();

      const { anio, mes } = obtenerFechaHoraPeru();
      const randomId = crypto.randomBytes(4).toString("hex");
      const nombreArchivo = `perfiles/${anio}/${mes}/persona_${id}_${Date.now()}_${randomId}.jpg`;

      await r2Client.send(
        new PutObjectCommand({
          Bucket: BUCKET_NAME,
          Key: nombreArchivo,
          Body: bufferOptimizado,
          ContentType: "image/jpeg",
        })
      );

      keySubidaR2 = nombreArchivo;
      final_foto_url = `${PUBLIC_DOMAIN}/${nombreArchivo}`;
    }

    // 3. Transacción MySQL rápida
    connection = await db.getConnection();
    await connection.beginTransaction();

    const sqlUpdate = `
      UPDATE persona SET 
        nombres = ?, apellido_paterno = ?, apellido_materno = ?, 
        documento_numero = ?, estado_laboral = ?, id_unidad = ?, 
        id_grupo = ?, regimen = ?, celular = ?, foto_perfil = ?,
        correo = ?, genero = ?
      WHERE id_persona = ?
    `;

    const [updateRes] = await connection.query(sqlUpdate, [
      nombres.toUpperCase().trim(),
      apellido_paterno.toUpperCase().trim(),
      apellido_materno ? apellido_materno.toUpperCase().trim() : "",
      String(documento_numero).trim(),
      estado_laboral || "ACTIVO",
      id_unidad ? Number(id_unidad) : null,
      id_grupo || null,
      regimen || "LOCADOR",
      celular || null,
      final_foto_url,
      correo ? correo.toLowerCase().trim() : null,
      genero ? genero.toUpperCase().trim() : null,
      id,
    ]);

    if (updateRes.affectedRows === 0) {
      await connection.rollback();
      if (keySubidaR2) {
        r2Client.send(new DeleteObjectCommand({ Bucket: BUCKET_NAME, Key: keySubidaR2 })).catch(() => {});
      }
      return res.status(404).json({ success: false, message: "Trabajador no encontrado." });
    }

    const [rows] = await connection.query(
      `SELECT u.nombre_unidad 
       FROM persona as p 
       INNER JOIN unidad_organica as u ON p.id_unidad = u.id_unidad 
       WHERE p.id_persona = ?`,
      [id]
    );

    await connection.commit();
    personasCacheVersion++;

    res.json({
      success: true,
      nombre_unidad: rows[0]?.nombre_unidad,
      foto_url: final_foto_url,
    });
  } catch (error) {
    if (connection) {
      try { await connection.rollback(); } catch (_) {}
    }
    // Limpia archivo huérfano en R2 si falló MySQL
    if (keySubidaR2) {
      r2Client.send(new DeleteObjectCommand({ Bucket: BUCKET_NAME, Key: keySubidaR2 })).catch(() => {});
    }
    res.status(500).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});
// --- RUTA PARA EL MAPA Y LA TABLA ---
// --- RUTA ACTUALIZADA PARA EL MAPA Y LA TABLA ---
app.get("/ocurrencias", async (req, res) => {
  try {
    const sql = `
            SELECT 
                o.id, 
                o.descripcion, 
                o.fecha, 
                o.latitud, 
                o.longitud, 
                o.lugar,
                m.nombre AS modalidad,
              
                CONCAT(p.nombres, ' ', p.apellido_paterno) AS registrado_por
            FROM ocurrencias o
            LEFT JOIN cat_modalidad m ON o.modalidad_id = m.id
            LEFT JOIN usuarios_sistema u ON o.usuario_id = u.id_usuario
            LEFT JOIN persona p ON u.id_persona = p.id_persona
           
            ORDER BY o.fecha DESC
        `;
    const [results] = await db.query(sql);
    res.json(results); // Aquí enviamos el Array de resultados
  } catch (err) {
    console.error("ERROR EN SQL:", err.message);
    // IMPORTANTE: Devolvemos un array vacío para que el frontend no explote
    res.status(500).json([]);
  }
});
// Ejemplo en tu API http://192.168.1.15:3000/poligonos-jv
app.get("/importar-geometria", async (req, res) => {
  try {
    const fs = require("fs");
    const data = JSON.parse(fs.readFileSync("./jv.json", "utf8"));

    await db.query("TRUNCATE TABLE jv_poligono_gis");

    for (const feature of data.features) {
      const nombre = feature.properties.name;
      const coords = feature.geometry.coordinates[0];

      // Creamos el texto WKT invirtiendo el orden: -12 primero, luego espacio, luego -77
      // Resultado esperado: "POLYGON((-12.07 -77.04, -12.08 -77.05...))"
      const wktPoints = coords.map((p) => `${p[1]} ${p[0]}`).join(",");
      const wkt = `POLYGON((${wktPoints}))`;

      // Insertamos usando ST_GeomFromText
      await db.query(
        "INSERT INTO jv_poligono_gis (nombre_cuadrante, area_poligono) VALUES (?, ST_GeomFromText(?))",
        [nombre, wkt],
      );
    }
    res.send("<h1>¡ORDEN FORZADO COMPLETADO!</h1>");
  } catch (error) {
    res.status(500).send(error.message);
  }
});
//aopp esto es para mostrar
app.get("/poligonos-jv", async (req, res) => {
  try {
    const [rows] = await db.query(`
            SELECT 
                nombre_cuadrante as nombre, 
                ST_AsGeoJSON(area_poligono, 6, 2) as geometria 
            FROM jv_poligono_gis
        `);

    const resultado = rows.map((fila) => {
      let geoFinal;

      // Si ya es un objeto, lo usamos directo. Si es string, lo parseamos.
      if (typeof fila.geometria === "object" && fila.geometria !== null) {
        geoFinal = fila.geometria;
      } else {
        try {
          geoFinal = JSON.parse(fila.geometria);
        } catch (e) {
          geoFinal = null; // O un polígono vacío por defecto
        }
      }

      return {
        nombre: fila.nombre,
        geometria: geoFinal,
      };
    });

    res.json(resultado);
  } catch (error) {
    console.error("Error al obtener polígonos:", error);
    res.status(500).json({ error: error.message });
  }
});

//para importar http://localhost:3000/importar-geometria-pnp
app.get("/importar-geometria-pnp", async (req, res) => {
  try {
    const fs = require("fs");
    // Asegúrate de que este sea el JSON con los cuadrantes de la PNP
    const data = JSON.parse(fs.readFileSync("./cuadrantes.json", "utf8"));

    // Limpiamos la tabla PNP antes de cargar
    await db.query("TRUNCATE TABLE pnp_poligono_gis");

    for (const feature of data.features) {
      const nombre = feature.properties.name || "Sin nombre";
      const coords = feature.geometry.coordinates[0];

      // Inversión para Lima: Latitud (-12) primero para el WKT
      const wktPoints = coords.map((p) => `${p[1]} ${p[0]}`).join(",");
      const wkt = `POLYGON((${wktPoints}))`;

      await db.query(
        "INSERT INTO pnp_poligono_gis (nombre_cuadrante, area_poligono) VALUES (?, ST_GeomFromText(?))",
        [nombre, wkt],
      );
    }
    res.send("<h1>¡Datos de PNP cargados exitosamente!</h1>");
  } catch (error) {
    console.error(error);
    res.status(500).send("Error en carga PNP: " + error.message);
  }
});

//mostrar pnmp  http://192.168.1.15:3000/poligonos-pnp
app.get("/poligonos-pnp", async (req, res) => {
  try {
    // Consultamos a la tabla pnp_poligono_gis
    const [rows] = await db.query(`
            SELECT 
                nombre_cuadrante as nombre, 
                ST_AsGeoJSON(area_poligono, 6, 2) as geometria 
            FROM pnp_poligono_gis
        `);

    const resultado = rows.map((fila) => {
      let geoFinal;

      // Validación de seguridad para el formato de geometría
      if (typeof fila.geometria === "object" && fila.geometria !== null) {
        geoFinal = fila.geometria;
      } else {
        try {
          geoFinal = JSON.parse(fila.geometria);
        } catch (e) {
          geoFinal = null;
        }
      }

      return {
        nombre: fila.nombre,
        geometria: geoFinal,
      };
    });

    res.json(resultado);
  } catch (error) {
    console.error("Error al obtener polígonos PNP:", error);
    res.status(500).json({ error: error.message });
  }
});

//ESTO ES PARA VER UNIFICADO

// Caché en memoria RAM del servidor
let cachePoligonos = {
    jv: { data: null, timestamp: 0 },
    pnp: { data: null, timestamp: 0 }
};
const CACHE_TTL = 15 * 60 * 1000; // 15 minutos (puedes ajustarlo)

app.get("/poligonos", async (req, res) => {
  const { tipo } = req.query;
  
  // Validar que el tipo sea estrictamente 'jv' o 'pnp'
  const tiposValidos = ["jv", "pnp"];
  if (!tipo || !tiposValidos.includes(tipo)) {
    return res.status(400).json({ 
      error: "Parámetro 'tipo' inválido o ausente. Los valores permitidos son: jv, pnp." 
    });
  }

  const ahora = Date.now();

  // 1. Verificar si tenemos los datos en caché y siguen vigentes
  if (cachePoligonos[tipo].data && (ahora - cachePoligonos[tipo].timestamp < CACHE_TTL)) {
    console.log(`[CACHÉ] Entregando polígonos '${tipo}' desde memoria RAM (Sin tocar MySQL)`);
    return res.json(cachePoligonos[tipo].data);
  }

  try {
    let query = "";

    if (tipo === "jv") {
      query = `SELECT nombre_cuadrante as nombre, ST_AsGeoJSON(ST_Simplify(area_poligono, 0.0001)) as geometria, 'jv' as fuente FROM jv_poligono_gis`;
    } else if (tipo === "pnp") {
      query = `SELECT nombre_cuadrante as nombre, ST_AsGeoJSON(ST_Simplify(area_poligono, 0.0001)) as geometria, 'pnp' as fuente FROM pnp_poligono_gis`;
    }

    const [rows] = await db.query(query);

    const resultado = rows.map((fila) => ({
      nombre: fila.nombre,
      fuente: fila.fuente,
      geometria:
        typeof fila.geometria === "string"
          ? JSON.parse(fila.geometria)
          : fila.geometria,
    }));

    // 2. Guardar el resultado procesado en la caché antes de responder
    cachePoligonos[tipo] = {
      data: resultado,
      timestamp: ahora
    };

    console.log(`[MYSQL] Consultando base de datos para polígonos '${tipo}'`);
    res.json(resultado);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// --- para listar---

// server.js
// En tu server.js

// LISTAR PROVINCIAS (Con el nombre del departamento)
app.get("/provincias", async (req, res) => {
  try {
    const sql = `
            SELECT p.*, d.nombre_departamento 
            FROM provincia p 
            INNER JOIN departamento d ON p.id_departamento = d.id_departamento 
            WHERE p.estado = 1 
            ORDER BY p.id_provincia DESC`;
    const [rows] = await db.query(sql);
    res.json(rows);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// LISTAR DEPARTAMENTOS (Para el Picker)
app.get("/departamentos", async (req, res) => {
  try {
    const [rows] = await db.query(
      "SELECT id_departamento, nombre_departamento FROM departamento WHERE estado = 1",
    );
    res.json(rows);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// INSERTAR PROVINCIA
app.post("/provincias", async (req, res) => {
  try {
    const { nombre_provincia, id_departamento } = req.body;
    const sql =
      "INSERT INTO provincia (nombre_provincia, id_departamento, estado) VALUES (?, ?, 1)";
    await db.query(sql, [nombre_provincia, id_departamento]);
    res.json({ success: true, message: "Provincia creada" });
  } catch (err) {
    res.status(500).json({ success: false, message: err.message });
  }
});

// INSERTAR O ACTUALIZAR PROVINCIA
app.post("/provincias", async (req, res) => {
  try {
    const { nombre_provincia, id_departamento, id_provincia } = req.body;
    const nombre = nombre_provincia.toUpperCase().trim();

    if (id_provincia) {
      // EDITAR
      await db.query(
        "UPDATE provincia SET nombre_provincia = ?, id_departamento = ? WHERE id_provincia = ?",
        [nombre, id_departamento, id_provincia],
      );
    } else {
      // NUEVO
      await db.query(
        "INSERT INTO provincia (nombre_provincia, id_departamento, estado) VALUES (?, ?, 1)",
        [nombre, id_departamento],
      );
    }
    res.json({ success: true });
  } catch (err) {
    res.status(500).json({ success: false, message: err.message });
  }
});

// DESACTIVAR PROVINCIA (Borrado Lógico)
app.patch("/provincias/:id/desactivar", async (req, res) => {
  try {
    await db.query("UPDATE provincia SET estado = 0 WHERE id_provincia = ?", [
      req.params.id,
    ]);
    res.json({ success: true });
  } catch (err) {
    res.status(500).json({ success: false });
  }
});
// --- CRUD DISTRITO CON JERARQUÍA Y MODALES ---
// LISTAR DISTRITOS (Con Provincia y Departamento)
app.get("/distritos", async (req, res) => {
  try {
    const sql = `
            SELECT d.*, p.nombre_provincia, dep.nombre_departamento, dep.id_departamento
            FROM distrito d
            INNER JOIN provincia p ON d.id_provincia = p.id_provincia
            INNER JOIN departamento dep ON p.id_departamento = dep.id_departamento
            WHERE d.estado = 1 
            ORDER BY d.id_distrito DESC`;
    const [rows] = await db.query(sql);
    res.json(rows);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// LISTAR PROVINCIAS POR DEPARTAMENTO (Para el filtro en cascada)
app.get("/provincias/filtro/:id_dep", async (req, res) => {
  try {
    const { id_dep } = req.params;
    const [rows] = await db.query(
      "SELECT id_provincia, nombre_provincia FROM provincia WHERE id_departamento = ? AND estado = 1",
      [id_dep],
    );
    res.json(rows);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// INSERTAR DISTRITO
app.post("/distritos", async (req, res) => {
  try {
    const { nombre_distrito, id_provincia } = req.body;
    const sql =
      "INSERT INTO distrito (nombre_distrito, id_provincia, estado) VALUES (?, ?, 1)";
    await db.query(sql, [nombre_distrito, id_provincia]);
    res.json({ success: true });
  } catch (err) {
    res.status(500).json({ success: false, message: err.message });
  }
});
// EDITAR DISTRITO
app.put("/distritos/:id", async (req, res) => {
  try {
    const { id } = req.params;
    const { nombre_distrito, id_provincia } = req.body;
    const sql =
      "UPDATE distrito SET nombre_distrito = ?, id_provincia = ? WHERE id_distrito = ?";
    await db.query(sql, [nombre_distrito.toUpperCase(), id_provincia, id]);
    res.json({ success: true });
  } catch (err) {
    res.status(500).json({ success: false, message: err.message });
  }
});

// BORRADO LÓGICO (DESACTIVAR)
app.patch("/distritos/:id/desactivar", async (req, res) => {
  try {
    const { id } = req.params;
    await db.query("UPDATE distrito SET estado = 0 WHERE id_distrito = ?", [
      id,
    ]);
    res.json({ success: true });
  } catch (err) {
    res.status(500).json({ success: false });
  }
});
// --- CRUD DEPARTAMENTO ---

// A. Listar departamentos activos
app.get("/departamentos", async (req, res) => {
  try {
    const sql =
      "SELECT id_departamento, nombre_departamento FROM departamento WHERE estado = 1 ORDER BY nombre_departamento ASC";
    const [results] = await db.query(sql);
    res.json(results);
  } catch (err) {
    res.status(500).json({ error: "Error al obtener departamentos" });
  }
});

// B. Insertar Departamento con VALIDACIÓN de duplicados
app.post("/departamentos", async (req, res) => {
  try {
    const { nombre_departamento } = req.body;

    if (!nombre_departamento) {
      return res
        .status(400)
        .json({ success: false, message: "El nombre es obligatorio" });
    }

    // 1. Validar si ya existe (sin importar mayúsculas/minúsculas)
    const [existentes] = await db.query(
      "SELECT id_departamento FROM departamento WHERE nombre_departamento = ? AND estado = 1",
      [nombre_departamento.trim().toUpperCase()],
    );

    if (existentes.length > 0) {
      return res.status(400).json({
        success: false,
        message: "Este departamento ya existe en la base de datos.",
      });
    }

    // 2. Insertar si no es duplicado
    const sql =
      "INSERT INTO departamento (nombre_departamento, estado) VALUES (?, 1)";
    const [result] = await db.query(sql, [
      nombre_departamento.trim().toUpperCase(),
    ]);

    res.json({ success: true, id: result.insertId });
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

// C. Actualizar Departamento
app.put("/departamentos/:id", async (req, res) => {
  try {
    const { id } = req.params;
    const { nombre_departamento } = req.body;

    // Validar que el nuevo nombre no lo tenga otro registro
    const [duplicado] = await db.query(
      "SELECT id_departamento FROM departamento WHERE nombre_departamento = ? AND id_departamento != ? AND estado = 1",
      [nombre_departamento, id],
    );

    if (duplicado.length > 0) {
      return res.status(400).json({
        success: false,
        message: "El nombre ya está en uso por otro departamento.",
      });
    }

    const sql =
      "UPDATE departamento SET nombre_departamento = ? WHERE id_departamento = ?";
    await db.query(sql, [nombre_departamento.toUpperCase(), id]);
    res.json({ success: true });
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

// D. Borrado Lógico (Cambiar estado)
app.delete("/departamentos/:id", async (req, res) => {
  try {
    const { id } = req.params;

    // OPCIONAL: Validar si tiene provincias asociadas antes de "eliminar"
    const [provincias] = await db.query(
      "SELECT id_provincia FROM provincia WHERE id_departamento = ? AND estado = 1",
      [id],
    );
    if (provincias.length > 0) {
      return res.status(400).json({
        success: false,
        message: "No se puede desactivar: tiene provincias asociadas.",
      });
    }

    const sql = "UPDATE departamento SET estado = 0 WHERE id_departamento = ?";
    await db.query(sql, [id]);
    res.json({ success: true });
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});
// --- RUTA 1: LISTAR TODAS LAS VÍAS (Con JOIN a tipos y distritos) ---
app.get("/vias", async (req, res) => {
  try {
    const sql = `
            SELECT 
                v.id_via, 
                v.nombre_via, 
                v.id_tipo_via, 
                v.id_distrito, 
                t.abreviatura,  -- Campo real en tu SQL
                t.descripcion,  -- Campo real en tu SQL
                d.nombre_distrito
            FROM via v
            INNER JOIN tipo_via t ON v.id_tipo_via = t.id_tipo_via
            INNER JOIN distrito d ON v.id_distrito = d.id_distrito
            WHERE v.estado = 1
            ORDER BY v.id_via DESC
        `;
    const [rows] = await db.query(sql);
    res.json(rows);
  } catch (err) {
    console.error("Error en GET /vias:", err);
    res.status(500).json({ error: err.message });
  }
});

// --- RUTA 2: LISTAR TIPOS DE VÍA (Para el Picker) ---
app.get("/tipos-via", async (req, res) => {
  try {
    // Seleccionamos abreviatura y descripcion según tu tabla
    const sql =
      "SELECT id_tipo_via, abreviatura, descripcion FROM tipo_via WHERE estado = 1";
    const [rows] = await db.query(sql);
    res.json(rows);
  } catch (err) {
    console.error("Error en GET /tipos-via:", err);
    res.status(500).json({ error: err.message });
  }
});

// --- RUTA 3: LISTAR DISTRITOS (Para el Picker) ---
app.get("/distritos/todos", async (req, res) => {
  try {
    const sql =
      "SELECT id_distrito, nombre_distrito FROM distrito WHERE estado = 1 ORDER BY nombre_distrito ASC";
    const [rows] = await db.query(sql);
    res.json(rows);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// --- RUTA 4: CREAR NUEVA VÍA ---
app.post("/vias", async (req, res) => {
  try {
    const { nombre_via, id_tipo_via, id_distrito } = req.body;
    const sql =
      "INSERT INTO via (id_tipo_via, nombre_via, id_distrito, estado) VALUES (?, ?, ?, 1)";
    const [result] = await db.query(sql, [
      id_tipo_via,
      nombre_via.toUpperCase(),
      id_distrito,
    ]);
    res.json({ success: true, id: result.insertId });
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

// --- RUTA 5: ACTUALIZAR VÍA EXISTENTE ---
app.put("/vias/:id", async (req, res) => {
  try {
    const { id } = req.params;
    const { nombre_via, id_tipo_via, id_distrito } = req.body;
    const sql =
      "UPDATE via SET id_tipo_via = ?, nombre_via = ?, id_distrito = ? WHERE id_via = ?";
    await db.query(sql, [
      id_tipo_via,
      nombre_via.toUpperCase(),
      id_distrito,
      id,
    ]);
    res.json({ success: true });
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

// --- RUTA 6: DESACTIVAR VÍA (Borrado Lógico) ---
app.patch("/vias/:id/desactivar", async (req, res) => {
  try {
    const { id } = req.params;
    const sql = "UPDATE via SET estado = 0 WHERE id_via = ?";
    await db.query(sql, [id]);
    res.json({ success: true });
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

// ==========================================
// 1. LISTADOS PARA LOS PICKERS (TODOS)
// ==========================================
// Esto evita que el server se caiga si una tabla no existe
const consultarTabla = async (sql, res) => {
  try {
    const [rows] = await db.query(sql);
    res.json(rows || []);
  } catch (err) {
    console.error("Error en query:", sql, err.message);
    res
      .status(500)
      .json({ error: "Error en la base de datos", detalle: err.message });
  }
};

// --- LISTADO DE PICKERS ---
app.get("/vias", (req, res) => {
  consultarTabla(
    "SELECT id_via, nombre_via FROM via WHERE estado = 1 ORDER BY nombre_via ASC",
    res,
  );
});

app.get("/cuadras", (req, res) => {
  consultarTabla(
    "SELECT id_cuadra, numero_cuadra FROM cuadra ORDER BY numero_cuadra ASC",
    res,
  );
});

app.get("/jv-cuadrantes", (req, res) => {
  consultarTabla(
    "SELECT id_jv_cuadrante, nombre_cuadrante FROM jv_cuadrante ORDER BY nombre_cuadrante ASC",
    res,
  );
});

// Ruta para Sector PNP (Asegúrate que la tabla sea pnp_cuadrante)
app.get("/pnp-cuadrantes", async (req, res) => {
  try {
    const [rows] = await db.query(
      "SELECT id_pnp_cuadrante, codigo_cuadrante FROM pnp_cuadrante ORDER BY codigo_cuadrante ASC",
    );
    res.json(rows);
  } catch (err) {
    console.error("Error en PNP:", err.message);
    res.status(500).json({ error: "Fallo en tabla pnp_cuadrante" });
  }
});

app.get("/tipos-lugar", async (req, res) => {
  try {
    // Filtramos por estado = 1 para que el Picker solo jale los activos
    const [rows] = await db.query(
      "SELECT id_tipo, nombre_tipo FROM tipos_lugar WHERE estado = 1 ORDER BY nombre_tipo ASC",
    );
    res.json(rows);
  } catch (err) {
    console.error("Error en Tipo Lugar:", err.message);
    res.status(500).json({ error: "Fallo al obtener tipos" });
  }
});
// ==========================================
// 2. CRUD DE LUGARES (CON TODOS LOS FK)
// ==========================================
// Listar Lugares con nombres de fecha_eventos
// Listar lugares activos
app.post("/lugares", async (req, res) => {
  // 1. Recibimos los datos del celular
  const {
    nombre_lugar,
    direccion,
    id_via,
    id_cuadra,
    id_tipo_lugar,
    id_jv_cuadrante,
    id_pnp_cuadrante,
    latitud,
    longitud,
  } = req.body;

  console.log("Datos recibidos para insertar:", req.body);

  try {
    // 2. Creamos el punto WKT para la columna posicion_gps (Obligatorio)
    // Usamos lat/lon o 0,0 si vienen vacíos
    const lat = latitud || 0;
    const lon = longitud || 0;
    const puntoWKT = `POINT(${lat} ${lon})`;

    // 3. SQL: Insertamos en las columnas base.
    // El trigger se encargará de las que terminan en _asig.
    const sql = `INSERT INTO lugar 
            (nombre_lugar, direccion, id_via, id_cuadra, id_tipo_lugar, 
             id_pnp_cuadrante, id_jv_cuadrante, 
             latitud, longitud, posicion_gps) 
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ST_GeomFromText(?))`;

    const [result] = await db.query(sql, [
      nombre_lugar ? nombre_lugar.toUpperCase() : "SIN NOMBRE",
      direccion || "SIN DIRECCIÓN",
      id_via || null,
      id_cuadra || null,
      id_tipo_lugar || null,
      id_pnp_cuadrante || null,
      id_jv_cuadrante || null,
      latitud || null,
      longitud || null,
      puntoWKT,
    ]);

    res.json({ success: true, id: result.insertId });
  } catch (err) {
    console.error("ERROR SQL AL GUARDAR:", err.sqlMessage);
    res.status(500).json({
      error: err.sqlMessage || "Error al insertar en la base de datos",
    });
  }
});
app.get("/lugares", async (req, res) => {
  try {
    // Consultamos solo la tabla lugar para evitar el error de "Table doesn't exist"
    const sql = `SELECT id_lugar, nombre_lugar, direccion, id_via, id_tipo_lugar, estado FROM lugar ORDER BY id_lugar DESC`;
    const [rows] = await db.query(sql);
    res.json(rows);
  } catch (err) {
    console.error("Error SQL:", err.message);
    res.status(500).json({ error: err.message });
  }
});

// RUTA PARA EL SLICER (Switch)
app.patch("/lugares/:id/estado", async (req, res) => {
  const { id } = req.params;
  const { estado } = req.body;
  try {
    await db.query("UPDATE lugar SET estado = ? WHERE id_lugar = ?", [
      estado,
      id,
    ]);
    res.json({ success: true });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

//WHERE L.estado = 1 AGREGAR ANTES DE AND
app.get("/lugares-giss", async (req, res) => {
  try {
    const sql = `
            SELECT 
                L.id_lugar, 
                L.nombre_lugar, 
                V.nombre_via, 
                L.latitud, 
                L.longitud,
                T.nombre_tipo as tipo,
                P.codigo_cuadrante as nom_pnp, 
                J.nombre_cuadrante as nom_jv
            FROM lugar L
            LEFT JOIN via V ON L.id_via = V.id_via
            LEFT JOIN tipos_lugar T ON L.id_tipo_lugar = T.id_tipo
            LEFT JOIN pnp_cuadrante P ON L.id_pnp_cuadrante = P.id_pnp_cuadrante
            LEFT JOIN jv_cuadrante J ON L.id_jv_cuadrante = J.id_jv_cuadrante
        WHERE L.id_tipo_lugar != 4;
        `;
    const [rows] = await db.query(sql);

    const resultado = rows.map((f) => ({
      id: f.id_lugar,
      nombre: f.nombre_lugar,
      direccion: f.nombre_via || "",
      tipo: f.tipo || "GENERAL",
      pnp: f.nom_pnp || "N/A", // Para filtrar en el TSX
      jv: f.nom_jv || "N/A", // Para filtrar en el TSX
      coords: [parseFloat(f.latitud), parseFloat(f.longitud)], // Tu formato preferido
    }));

    res.json(resultado);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// --- RUTA CONSOLIDADA PARA REPORTES DINÁMICOS ---
app.post("/reportar", async (req, res) => {
  const {
    id_usuario,
    id_modalidad,
    grupo,
    id_origen,
    descripcion,
    hora_alerta,
    hora_llegada,
    hora_repliegue,
    latitud,
    longitud,
    camaras,
    id_tipo_vehiculo,
    placa_agresor,
  } = req.body;

  const conn = await db.getConnection();
  try {
    await conn.beginTransaction();

    // 1. Insertar en ocurrencia_registro (con el ENUM 'grupo' y los 3 TIME)
    const [resReg] = await conn.execute(
      `INSERT INTO ocurrencia_registro 
            (id_usuario, id_modalidad, grupo, id_origen, descripcion, hora_alerta, hora_llegada, hora_repliegue, latitud, longitud, fecha_registro) 
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW())`,
      [
        id_usuario,
        id_modalidad,
        grupo,
        id_origen,
        descripcion,
        hora_alerta,
        hora_llegada,
        hora_repliegue,
        latitud,
        longitud,
      ],
    );

    const lastId = resReg.insertId;

    // 2. Detalle si es Cámaras
    if (id_origen === 1 && camaras) {
      for (let id_cam of camaras) {
        await conn.execute(
          "INSERT INTO detalle_camara_ocurrencia (id_ocurrencia, id_camara) VALUES (?, ?)",
          [lastId, id_cam],
        );
      }
    }

    // 3. Detalle si es Patrullaje
    if (id_origen === 2) {
      await conn.execute(
        "INSERT INTO detalle_agresores_ocurrencia (id_ocurrencia, id_tipo_vehiculo, placa_agresor) VALUES (?, ?, ?)",
        [lastId, id_tipo_vehiculo, placa_agresor],
      );
    }

    await conn.commit();
    res.json({ success: true, message: "Ocurrencia y tiempos registrados" });
  } catch (err) {
    await conn.rollback();
    res.status(500).json({ success: false, error: err.message });
  } finally {
    conn.release();
  }
});

//para ocurrencias_registro 1.
app.get("/catalogos/completos", async (req, res) => {
  let connection;
  try {
    connection = await db.getConnection();

    // Ejecutar consultas en paralelo
    const [
      modalidades, // cat_modalidad
      usuarios, // usuarios_sistema + persona
      lugares, // lugar
      origenes, // origen
    ] = await Promise.all([
      connection.query(
        "SELECT id AS value, nombre AS label FROM cat_modalidad ORDER BY nombre",
      ),
      connection.query(`
                SELECT 
                    u.id_usuario AS value, 
                    CONCAT(p.nombres, ' ', p.apellido_paterno, ' ', COALESCE(p.apellido_materno, '')) AS label 
                FROM usuarios_sistema u 
                INNER JOIN persona p ON u.id_usuario = p.id_persona
                WHERE p.estado_laboral = 'ACTIVO'
                ORDER BY p.apellido_paterno, p.nombres
            `),
      connection.query(
        "SELECT id_lugar AS value, nombre_lugar AS label FROM lugar ORDER BY nombre_lugar",
      ),
      connection.query(
        "SELECT id_origen AS value, descripcion AS label FROM origen ORDER BY descripcion",
      ),
    ]);

    res.json({
      usuarios: usuarios[0],
      lugares: lugares[0],
      modalidades: modalidades[0],
      origenes: origenes[0],
    });
  } catch (error) {
    console.error("Error catálogos:", error);
    res.status(500).json({ error: "Error cargando catálogos" });
  } finally {
    if (connection) connection.release();
  }
});
app.post("/ocurrencias/registrar", async (req, res) => {
  let connection;
  try {
    connection = await db.getConnection();
    await connection.beginTransaction();

    const {
      id_usuario,
      id_lugar,
      id_modalidad,
      id_origen,
      descripcion,
      hora_alerta,
      hora_llegada,
      hora_repliegue,
      latitud_gps,
      longitud_gps,
      nombre_punto_gps,
      referencia,
      unidad_encargada,
      fecha_evento,
      grupo,
      fotos,
    } = req.body;

    const limpiarId = (val) => {
      const num = parseInt(val);
      return isNaN(num) || num <= 0 ? null : num;
    };

    const v_usuario = limpiarId(id_usuario);
    const v_lugar = limpiarId(id_lugar);
    const v_modalidad = limpiarId(id_modalidad);
    const v_origen = limpiarId(id_origen);

    // VALIDACIONES BÁSICAS
    if (!v_usuario) throw new Error("ID de usuario requerido.");
    if (!v_lugar) throw new Error("Lugar/sector requerido.");
    if (!v_modalidad) throw new Error("Modalidad requerida.");
    if (!grupo || !["1", "2", "3", "4"].includes(grupo))
      throw new Error("Grupo inválido (1-4).");
    if (!descripcion?.trim()) throw new Error("Descripción requerida.");

    // SQL DE INSERCIÓN SIN id_tipo_ocurrencia
    const sql = `INSERT INTO ocurrencia_registro (
            descripcion, hora_alerta, hora_llegada, 
            hora_repliegue, id_lugar, id_usuario, id_modalidad, 
            latitud_gps, longitud_gps, nombre_punto_gps, referencia, 
            unidad_encargada, fecha_reporte, fecha_evento, estado, grupo, id_origen
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW(), ?, 'PENDIENTE', ?, ?)`;

    const [result] = await connection.query(sql, [
      descripcion,
      hora_alerta || null,
      hora_llegada || null,
      hora_repliegue || null,
      v_lugar,
      v_usuario,
      v_modalidad,
      parseFloat(latitud_gps) || null,
      parseFloat(longitud_gps) || null,
      nombre_punto_gps || null,
      referencia || null,
   unidad_encargada || null,
      fecha_evento || null,
      grupo,
      v_origen,
    ]);

    const id_nueva = result.insertId;

    // PROCESAMIENTO DE FOTOS
    if (fotos && Array.isArray(fotos) && fotos.length > 0) {
      const uploadPromises = fotos
        .filter((f) => f && f.base64_data)
        .map((f) =>
          cloudinary.uploader.upload(f.base64_data, {
            folder: "serenazgo/ocurrencias",
            resource_type: "auto",
          }),
        );

      const uploadResults = await Promise.all(uploadPromises);
      const photoValues = uploadResults.map((r) => [
        id_nueva,
        r.secure_url,
        r.public_id,
      ]);

      await connection.query(
        "INSERT INTO foto_ocurrencia_registro (id_ocurrencia, url_imagen, public_id) VALUES ?",
        [photoValues],
      );
    }

    await connection.commit();
    res.status(201).json({
      success: true,
      message: "Ocurrencia registrada exitosamente",
      id: id_nueva,
    });
  } catch (error) {
    if (connection) await connection.rollback();
    console.error("ERROR EN REGISTRO:", error);
    res.status(400).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});

// para camara verificado
app.get("/catalogos/completo/cam", async (req, res) => {
  let connection;
  try {
    connection = await db.getConnection();

    const [modalidadesRes, usuariosRes, lugaresRes, origenesRes, camarasRes] =
      await Promise.all([
        // Modalidades
        connection.query(
          "SELECT id AS value, nombre AS label FROM cat_modalidad ORDER BY nombre",
        ),

        // Usuarios (Concatenados)
        connection.query(`
                SELECT 
                    u.id_usuario AS value, 
                    CONCAT(p.apellido_paterno, ' ', p.apellido_materno, ', ', p.nombres) AS label 
                FROM usuarios_sistema u 
                INNER JOIN persona p ON u.id_usuario = p.id_persona
                WHERE p.estado_laboral = 'ACTIVO'
                ORDER BY p.apellido_paterno, p.nombres
            `),

        // Lugares
        connection.query(
          "SELECT id_lugar AS value, nombre_lugar AS label FROM lugar ORDER BY nombre_lugar",
        ),

        // Orígenes
        connection.query(
          "SELECT id_origen AS value, descripcion AS label FROM origen ORDER BY descripcion",
        ),

        // CÁMARAS: Aquí incluimos el código en el label usando CONCAT
        connection.query(`
                SELECT 
                    id_camara AS value, 
                    CONCAT(codigo_camara, ' - ', nombre_camara) AS label 
                FROM camara 
                ORDER BY codigo_camara ASC
            `),
      ]);

    res.json({
      usuarios: usuariosRes[0],
      lugares: lugaresRes[0],
      modalidades: modalidadesRes[0],
      origenes: origenesRes[0],
      camara: camarasRes[0],
    });
  } catch (error) {
    console.error("Error catálogos:", error);
    res.status(500).json({ error: "Error cargando catálogos" });
  } finally {
    if (connection) connection.release();
  }
});
app.post("/ocurrencias/registrar/cam", async (req, res) => {
  let connection;
  try {
    connection = await db.getConnection();
    await connection.beginTransaction();

    const {
      id_usuario,
      id_lugar,
      id_modalidad,
      id_origen,
      id_camara,
      descripcion,
      hora_alerta,
      hora_llegada,
      hora_repliegue,
      latitud_gps,
      longitud_gps,
      nombre_punto_gps,
      referencia,
      unidad_encargada,
      fecha_evento,
      grupo,
      fotos,
    } = req.body;

    // 1. INSERTAR OCURRENCIA (Incluyendo GPS para evitar el error de default value)
    const sqlOcurrencia = `INSERT INTO ocurrencia_registro (
            descripcion, hora_alerta, hora_llegada, hora_repliegue, 
            id_lugar, id_usuario, id_modalidad, id_origen,
            latitud_gps, longitud_gps, nombre_punto_gps, referencia, 
            unidad_encargada, fecha_reporte, fecha_evento, estado, grupo
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW(), ?, 'PENDIENTE', ?)`;

    const [resOcurrencia] = await connection.query(sqlOcurrencia, [
      descripcion,
      hora_alerta || null,
      hora_llegada || null,
      hora_repliegue || null,
      id_lugar,
      id_usuario,
      id_modalidad,
      id_origen,
      latitud_gps || 0, // GPS captado del celular
      longitud_gps || 0, // GPS captado del celular
      nombre_punto_gps || "",
      referencia || "",
   unidad_encargada || null,
      fecha_evento,
      grupo,
    ]);

    const id_nueva_ocurrencia = resOcurrencia.insertId;

    // 2. INSERTAR EN detalle_camara (Vínculo con la tabla camara)
    if (id_camara) {
      // 1. Convertimos el string '7,9,20' en un array real [7, 9, 20]
      const idsCamaras = id_camara.split(",").map((id) => id.trim());

      // 2. Definimos la consulta
      const sqlDetalleCamara =
        "INSERT INTO detalle_camara_ocurrencia (id_ocurrencia, id_camara) VALUES (?, ?)";

      // 3. Ejecutamos un insert por cada cámara usando un bucle for...of
      // Esto asegura que cada cámara se guarde como un número individual
      for (const id of idsCamaras) {
        if (id) {
          // Verificamos que el ID no esté vacío
          await connection.query(sqlDetalleCamara, [id_nueva_ocurrencia, id]);
        }
      }
    }

    // 3. PROCESAR FOTOS (Subida a Cloudinary)
    if (fotos && Array.isArray(fotos) && fotos.length > 0) {
      const uploadPromises = fotos
        .filter((f) => f && f.base64_data)
        .map((f) =>
          cloudinary.uploader.upload(f.base64_data, {
            folder: "serenazgo/ocurrencias",
            resource_type: "auto",
          }),
        );

      const uploadResults = await Promise.all(uploadPromises);

      const photoValues = uploadResults.map((r) => [
        id_nueva_ocurrencia,
        r.secure_url,
        r.public_id,
      ]);

      await connection.query(
        "INSERT INTO foto_ocurrencia_registro (id_ocurrencia, url_imagen, public_id) VALUES ?",
        [photoValues],
      );
    }

    await connection.commit();
    res.status(201).json({ success: true, id: id_nueva_ocurrencia });
  } catch (error) {
    if (connection) await connection.rollback();
    console.error("ERROR:", error);
    res.status(400).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});
// para camara verificado 1
app.get("/catalogos/completo/camn", async (req, res) => {
  let connection;
  const tipoLugar = req.query.tipoLugar || 5;
  try {
    connection = await db.getConnection();

    const [
      modalidadesRes,
      usuariosRes,
      lugaresRes,
      origenesRes,
      camarasRes,
      tiposPatrullajeRes, // Resultado para tipo_patrullaje
      modPatrullajeRes, // Resultado para modalidad_patrullaje
    ] = await Promise.all([
      // 1. Modalidades de Ocurrencia
      connection.query(
        "SELECT id AS value, nombre AS label FROM cat_modalidad ORDER BY nombre",
      ),

      // 2. Usuarios
      connection.query(`
                SELECT 
                    u.id_usuario AS value, 
                    CONCAT(p.apellido_paterno, ' ', p.apellido_materno, ', ', p.nombres) AS label 
                FROM usuarios_sistema u 
                INNER JOIN persona p ON u.id_usuario = p.id_persona
                WHERE p.estado_laboral = 'ACTIVO'
                ORDER BY p.apellido_paterno, p.nombres
            `),

      // 3. Lugares
      connection.query(
        `
                SELECT 
                    l.id_lugar AS value, 
                    CONCAT(tv.abreviatura, ' ', v.nombre_via, ' CDRA. ', c.numero_cuadra) AS label 
                FROM lugar l
                INNER JOIN cuadra c ON l.id_cuadra = c.id_cuadra
                INNER JOIN via v ON l.id_via = v.id_via
                INNER JOIN tipo_via tv ON v.id_tipo_via = tv.id_tipo_via
                WHERE l.id_tipo_lugar = ?
                ORDER BY v.nombre_via ASC, c.numero_cuadra ASC
            `,
        [tipoLugar],
      ),
      // 4. Orígenes
      connection.query(
        "SELECT id_origen AS value, descripcion AS label FROM origen ORDER BY descripcion",
      ),

      // 5. Cámaras
      connection.query(`
                SELECT 
                    id_camara AS value, 
                    CONCAT(codigo_camara, ' - ', nombre_camara) AS label 
                FROM camara 
                ORDER BY codigo_camara ASC
            `),

      // 6. NUEVO: Catálogo de Tipo de Patrullaje
      connection.query(
        "SELECT id_tipop AS value, nombre AS label FROM tipo_patrullaje ORDER BY nombre",
      ),

      // 7. NUEVO: Catálogo de Modalidad de Patrullaje
      connection.query(
        "SELECT id_modalidadp AS value, nombre AS label FROM modalidad_patrullaje ORDER BY nombre",
      ),
    ]);

    // Enviamos todo consolidado al frontend
    res.json({
      usuarios: usuariosRes[0],
      lugares: lugaresRes[0],
      modalidades: modalidadesRes[0],
      origenes: origenesRes[0],
      camara: camarasRes[0],
      tipos_patrullaje: tiposPatrullajeRes[0],
      modalidades_patrullaje: modPatrullajeRes[0],
    });
  } catch (error) {
    console.error("Error al cargar catálogos:", error);
    res.status(500).json({ error: "Error cargando catálogos" });
  } finally {
    if (connection) connection.release();
  }
});

app.post("/ocurrencias/registrar/camn", async (req, res) => {
  let connection;
  try {
    connection = await db.getConnection();
    await connection.beginTransaction();

    const {
      id_usuario,
      id_lugar,
      id_modalidad,
      id_origen,
      id_camara,
      id_tipop,
      id_modalidadp, // NUEVOS CAMPOS
      descripcion,
      hora_alerta,
      hora_llegada,
      hora_repliegue,
      latitud_gps,
      longitud_gps,
      nombre_punto_gps,
      referencia,
      unidad_encargada,
      fecha_evento,
      grupo,
      fotos,
    } = req.body;

    // 1. INSERTAR OCURRENCIA (Actualizado con los nuevos campos de patrullaje)
    const sqlOcurrencia = `INSERT INTO ocurrencia_registro (
            descripcion, hora_alerta, hora_llegada, hora_repliegue, 
            id_lugar, id_usuario, id_modalidad, id_origen,
            id_tipop, id_modalidadp, 
            latitud_gps, longitud_gps, nombre_punto_gps, referencia, 
            unidad_encargada, fecha_reporte, fecha_evento, estado, grupo
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW(), ?, 'PENDIENTE', ?)`;

    const [resOcurrencia] = await connection.query(sqlOcurrencia, [
      descripcion,
      hora_alerta || null,
      hora_llegada || null,
      hora_repliegue || null,
      id_lugar,
      id_usuario,
      id_modalidad,
      id_origen,
      id_tipop || null, // NUEVO
      id_modalidadp || null, // NUEVO
      latitud_gps || 0,
      longitud_gps || 0,
      nombre_punto_gps || "",
      referencia || "",
   unidad_encargada || null,
      fecha_evento,
      grupo,
    ]);

    const id_nueva_ocurrencia = resOcurrencia.insertId;

    // 2. INSERTAR EN detalle_camara_ocurrencia
    if (id_camara) {
      // Si el frontend envía un string como '7,9,20'
      const idsCamaras =
        typeof id_camara === "string"
          ? id_camara.split(",").map((id) => id.trim())
          : [id_camara];

      const sqlDetalleCamara =
        "INSERT INTO detalle_camara_ocurrencia (id_ocurrencia, id_camara) VALUES (?, ?)";

      for (const id of idsCamaras) {
        if (id) {
          await connection.query(sqlDetalleCamara, [id_nueva_ocurrencia, id]);
        }
      }
    }

    // 3. PROCESAR FOTOS (Cloudinary)
    if (fotos && Array.isArray(fotos) && fotos.length > 0) {
      const uploadPromises = fotos
        .filter((f) => f && f.base64_data)
        .map((f) =>
          cloudinary.uploader.upload(f.base64_data, {
            folder: "serenazgo/ocurrencias",
            resource_type: "auto",
          }),
        );

      const uploadResults = await Promise.all(uploadPromises);

      const photoValues = uploadResults.map((r) => [
        id_nueva_ocurrencia,
        r.secure_url,
        r.public_id,
      ]);

      await connection.query(
        "INSERT INTO foto_ocurrencia_registro (id_ocurrencia, url_imagen, public_id) VALUES ?",
        [photoValues],
      );
    }

    await connection.commit();
    res.status(201).json({ success: true, id: id_nueva_ocurrencia });
  } catch (error) {
    if (connection) await connection.rollback();
    console.error("ERROR REGISTRO:", error);
    res.status(400).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});

//cascada
// --- 1. ENDPOINT CONSOLIDADO (Ajustado para no cargar todos los lugares de golpe) ---
app.get("/catalogos/completo/camna", async (req, res) => {
  let connection;
  try {
    connection = await db.getConnection();

    const [
      modalidadesRes,
      usuariosRes,
      origenesRes,
      camarasRes,
      tiposPatrullajeRes,
      modPatrullajeRes,
      tiposViaRes, // Agregamos tipos de vía aquí para la carga inicial
    ] = await Promise.all([
      connection.query(
        "SELECT id AS value, nombre AS label FROM cat_modalidad ORDER BY nombre",
      ),
      connection.query(`
                SELECT u.id_usuario AS value, 
                CONCAT(p.apellido_paterno, ' ', p.apellido_materno, ', ', p.nombres) AS label 
                FROM usuarios_sistema u 
                INNER JOIN persona p ON u.id_usuario = p.id_persona
                WHERE p.estado_laboral = 'ACTIVO'
                ORDER BY p.apellido_paterno, p.nombres
            `),
      connection.query(
        "SELECT id_origen AS value, descripcion AS label FROM origen ORDER BY descripcion",
      ),
      connection.query(
        'SELECT id_camara AS value, CONCAT(codigo_camara, " - ", nombre_camara) AS label FROM camara ORDER BY codigo_camara ASC',
      ),
      connection.query(
        "SELECT id_tipop AS value, nombre AS label FROM tipo_patrullaje ORDER BY nombre",
      ),
      connection.query(
        "SELECT id_modalidadp AS value, nombre AS label FROM modalidad_patrullaje ORDER BY nombre",
      ),
      connection.query(
        "SELECT id_tipo_via AS value, abreviatura AS label FROM tipo_via ORDER BY abreviatura ASC",
      ),
    ]);

    res.json({
      usuarios: usuariosRes[0],
      modalidades: modalidadesRes[0],
      origenes: origenesRes[0],
      camara: camarasRes[0],
      tipos_patrullaje: tiposPatrullajeRes[0],
      modalidades_patrullaje: modPatrullajeRes[0],
      tipos_via: tiposViaRes[0], // Esto cargará el primer Picker
    });
  } catch (error) {
    console.error("Error al cargar catálogos:", error);
    res.status(500).json({ error: "Error cargando catálogos" });
  } finally {
    if (connection) connection.release();
  }
});

// --- 2. ENDPOINT PARA VÍAS (Depende de Tipo de Vía) ---
app.get("/catalogos/vias/:idTipoVia", async (req, res) => {
  try {
    const { idTipoVia } = req.params;
    const idNum = Number(idTipoVia);

    // Si es 11 o 13, responde vacío inmediatamente
    if (idNum === 11 || idNum === 13) {
      return res.json([]);
    }

    const rows = await obtenerConCache(`cat_vias_${idNum}`, async () => {
      const [r] = await db.query(
        "SELECT id_via AS value, nombre_via AS label FROM via WHERE id_tipo_via = ? AND (estado = 1 OR estado IS NULL) ORDER BY nombre_via ASC",
        [idNum]
      );
      return r;
    });

    res.json(rows);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// --- 3. ENDPOINT PARA CUADRAS (Depende de Vía - Retorna id_lugar) ---
app.get("/catalogos/cuadras/:idVia", async (req, res) => {
  try {
    const { idVia } = req.params;
    const { tipoLugar } = req.query;
    const cacheKey = `cat_cuadras_${idVia}_${tipoLugar || "all"}`;

    const rows = await obtenerConCache(cacheKey, async () => {
      let sql = `
        SELECT 
          l.id_lugar AS value, 
          CONCAT('CDRA. ', c.numero_cuadra) AS label 
        FROM lugar l
        INNER JOIN cuadra c ON l.id_cuadra = c.id_cuadra
        WHERE l.id_via = ?
      `;
      const params = [idVia];
      if (tipoLugar) {
        sql += ` AND l.id_tipo_lugar = ?`;
        params.push(tipoLugar);
      }
      sql += ` ORDER BY CAST(c.numero_cuadra AS UNSIGNED) ASC`;

      const [r] = await db.query(sql, params);
      return r;
    });
    res.json(rows);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});
// --- ENDPOINT PARA LUGARES POR VÍA (USO GENERAL / OTRO MÓDULO) ---
// --- ENDPOINT PARA LUGARES POR VÍA Y TIPO ---
// --- ENDPOINT PARA LUGARES POR VÍA (DEVUELVE TODO O FILTRA POR TIPO) ---
// Asegúrate de tener este endpoint en tu backend de Node.js
app.get("/catalogos/tipos-lugar", async (req, res) => {
  try {
    const rows = await obtenerConCache("cat_tipos_lugar", async () => {
      const [r] = await db.query(
        "SELECT id_tipo AS value, nombre_tipo AS label FROM tipos_lugar WHERE id_tipo IN (7, 8, 9, 10) ORDER BY id_tipo ASC"
      );
      return r;
    });
    res.json(rows);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});
// --- ENDPOINT CORREGIDO: LUGARES POR TIPO DE LUGAR (SIN VÍAS) ---
app.get("/catalogos/lugares-por-tipo/:idTipoLugar", async (req, res) => {
  try {
    const { idTipoLugar } = req.params; // Ej: 7, 8, 9 o 10
    const cacheKey = `cat_lugares_tipo_${idTipoLugar}`;

    const rows = await obtenerConCache(cacheKey, async () => {
      let sql = "";
      let params = [];

      // Si vienen varios tipos separados por coma (ej: "7,8,9,10")
      const esMultiple = idTipoLugar && idTipoLugar.includes(',');

      if (esMultiple) {
        // OPCIÓN 1: Solo el nombre_lugar limpio para los códigos 7, 8, 9, 10
        const tiposArray = idTipoLugar.split(',').map(t => t.trim());
        sql = `
          SELECT 
            l.id_lugar AS value, 
            l.nombre_lugar AS label 
          FROM lugar l
          WHERE l.id_tipo_lugar IN (${tiposArray.map(() => '?').join(',')})
          ORDER BY l.nombre_lugar ASC
        `;
        params.push(...tiposArray);
      } else {
        // OPCIÓN 2: Listar concatenando tipo y lugar para un tipo específico
        sql = `
          SELECT 
            l.id_lugar AS value, 
            CONCAT(UPPER(tl.nombre_tipo), ' - ', UPPER(l.nombre_lugar)) AS label 
          FROM lugar l
          INNER JOIN tipos_lugar tl ON tl.id_tipo = l.id_tipo_lugar
          WHERE l.id_tipo_lugar = ?
          ORDER BY l.nombre_lugar ASC
        `;
        params.push(idTipoLugar);
      }

      const [r] = await db.query(sql, params);
      return r;
    });

    res.json(rows);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});
// --- FIN DE CASCADA ---
app.post("/ocurrencias/registrar/modalidad", async (req, res) => {
  let connection;
  try {
    connection = await db.getConnection();
    await connection.beginTransaction();

    const {
      id_usuario,
      id_lugar,
      id_modalidad,
      id_origen,
      id_tipop,
      id_modalidadp,
      descripcion,
      hora_alerta,
      hora_llegada,
      hora_repliegue,
      latitud_gps,
      longitud_gps,
      nombre_punto_gps,
      referencia,
      unidad_encargada,
      fecha_evento,
      grupo,
      fotos,
    } = req.body;

    // 1. INSERTAR OCURRENCIA
    const sqlOcurrencia = `INSERT INTO ocurrencia_registro (
            descripcion, hora_alerta, hora_llegada, hora_repliegue, 
            id_lugar, id_usuario, id_modalidad, id_origen,
            id_tipop, id_modalidadp, 
            latitud_gps, longitud_gps, nombre_punto_gps, referencia, 
            unidad_encargada, fecha_reporte, fecha_evento, estado, grupo
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW(), ?, 'PENDIENTE', ?)`;

    const [resOcurrencia] = await connection.query(sqlOcurrencia, [
      descripcion,
      hora_alerta || null,
      hora_llegada || null,
      hora_repliegue || null,
      id_lugar,
      id_usuario,
      id_modalidad,
      id_origen, // Enviará 1 por defecto desde el front
      id_tipop || 1,
      id_modalidadp || 1,
      latitud_gps || 0,
      longitud_gps || 0,
      nombre_punto_gps || "",
      referencia || "",
   unidad_encargada || null,
      fecha_evento,
      grupo,
    ]);

    const id_nueva_ocurrencia = resOcurrencia.insertId;

    // 2. PROCESAR FOTOS (Cloudinary)
    // Se mantiene igual para que las evidencias se guarden correctamente
    if (fotos && Array.isArray(fotos) && fotos.length > 0) {
      const uploadPromises = fotos
        .filter((f) => f && f.base64_data)
        .map((f) =>
          cloudinary.uploader.upload(f.base64_data, {
            folder: "serenazgo/ocurrencias",
            resource_type: "auto",
          }),
        );

      const uploadResults = await Promise.all(uploadPromises);

      const photoValues = uploadResults.map((r) => [
        id_nueva_ocurrencia,
        r.secure_url,
        r.public_id,
      ]);

      await connection.query(
        "INSERT INTO foto_ocurrencia_registro (id_ocurrencia, url_imagen, public_id) VALUES ?",
        [photoValues],
      );
    }

    await connection.commit();
    res.status(201).json({ success: true, id: id_nueva_ocurrencia });
  } catch (error) {
    if (connection) await connection.rollback();
    console.error("ERROR REGISTRO:", error);
    res.status(400).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});

//obtener vehiculos
// 1. Obtener tipos de vehículo (para el primer dropdown)
app.get("/catalogos/tipos-vehiculo", async (req, res) => {
  try {
    const rows = await obtenerConCache("cat_tipos_vehiculo", async () => {
      const [r] = await db.query(
        "SELECT id_tipo_vehiculo as value, descripcion as label FROM tipo_vehiculo ORDER BY descripcion ASC"
      );
      return r;
    });
    res.json(rows);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});
// para jalar radios

app.get("/catalogos/radios", async (req, res) => {
  try {
    const rows = await obtenerConCache("cat_radios", async () => {
      const [r] = await db.query(
        "SELECT id_radio as value, issi_dolphin as label FROM radio ORDER BY issi_dolphin ASC"
      );
      return r;
    });
    res.json(rows);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.get("/catalogos/zonas", async (req, res) => {
  try {
    const rows = await obtenerConCache("cat_zonas", async () => {
      const [r] = await db.query(
        "SELECT id_zona as value, descripcion as label FROM zona ORDER BY descripcion ASC"
      );
      return r;
    });
    res.json(rows);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});
// Obtener vehículos por tipo que estén ACTIVOS
app.get("/catalogos/vehiculos-por-tipo/:idTipo", async (req, res) => {
  try {
    const { idTipo } = req.params;
    const rows = await obtenerConCache(`cat_vehiculos_tipo_${idTipo}`, async () => {
      const [r] = await db.query(
        `SELECT 
          numero_unidad,
          id_unidad as value, 
          CONCAT(placa, ' (N° ', numero_unidad, ')') as label 
         FROM sipcop_flota_municipal 
         WHERE id_tipo_vehiculo = ? AND estado = 1
         ORDER BY numero_unidad ASC`,
        [idTipo]
      );
      return r;
    });
    res.json(rows);
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: "Error al obtener la flota activa" });
  }
});


app.post("/ocurrencias/registrar/veh", async (req, res) => {
  let connection;
  try {
    connection = await db.getConnection();
    await connection.beginTransaction();

    const {
      id_usuario,
      id_lugar,
      id_modalidad,
      id_origen,
      id_tipop,
      id_modalidadp,
      vehiculos_detalle,
      descripcion,
      hora_alerta,
      hora_llegada,
      hora_repliegue,
      latitud_gps,
      longitud_gps,
      referencia,
      unidad_encargada,
      fecha_evento,
      grupo,
    } = req.body;

    const sqlOcurrencia = `INSERT INTO ocurrencia_registro (
            descripcion, hora_alerta, hora_llegada, hora_repliegue, 
            id_lugar, id_usuario, id_modalidad, id_origen,
            id_tipop, id_modalidadp, 
            latitud_gps, longitud_gps, referencia, 
            unidad_encargada, fecha_reporte, fecha_evento, estado, grupo
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW(), ?, 'PENDIENTE', ?)`;

    const [resOcurrencia] = await connection.query(sqlOcurrencia, [
      descripcion,
      hora_alerta || null,
      hora_llegada || null,
      hora_repliegue || null,
      id_lugar,
      id_usuario,
      id_modalidad,
      id_origen || 3,
      id_tipop || 1,
      id_modalidadp || 1,
      latitud_gps || 0,
      longitud_gps || 0,
      referencia || "",
   unidad_encargada || null,
      fecha_evento,
      grupo,
    ]);

    const id_nueva_ocu = resOcurrencia.insertId;

    if (id_tipop === 3 && vehiculos_detalle?.length > 0) {
      const values = vehiculos_detalle.map((v) => [
        id_nueva_ocu,
        v.id_tipo_vehiculo,
        v.id_unidad,
      ]);
      await connection.query(
        `INSERT INTO ocurrencia_vehiculo_detalle (id_ocurrencia, id_tipo_vehiculo, id_unidad) VALUES ?`,
        [values],
      );
    }

    await connection.commit();
    res.status(201).json({ success: true, id: id_nueva_ocu });
  } catch (error) {
    if (connection) await connection.rollback();
    res.status(400).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});
app.get("/catalogos/pnp-activos", async (req, res) => {
  try {
    const rows = await obtenerConCache("cat_pnp_activos", async () => {
      const [r] = await db.query(
        "SELECT id_pnp as value, CONCAT(apellidos, ', ', nombres) as label FROM cat_pnp WHERE estado = 1 ORDER BY apellidos ASC"
      );
      return r;
    });
    res.json(rows);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});
app.post("/ocurrencias/registrar/vehiv", async (req, res) => {
  let connection;
  let uploadedPublicIds = [];

  try {
    connection = await db.getConnection();
    await connection.beginTransaction();

    const {
      id_usuario,
      id_lugar,
      id_modalidad,
      id_origen,
      id_tipop,
      id_modalidadp,
      vehiculos_detalle,
      descripcion,
      hora_alerta,
      hora_llegada,
      hora_repliegue,
      latitud_gps,
      longitud_gps,
      referencia,
      unidad_encargada,
      fecha_evento,
      grupo,
      fotos,
    } = req.body;

    // 1. INSERTAR CABECERA
    const sqlOcurrencia = `INSERT INTO ocurrencia_registro (
            descripcion, hora_alerta, hora_llegada, hora_repliegue, 
            id_lugar, id_usuario, id_modalidad, id_origen,
            id_tipop, id_modalidadp, 
            latitud_gps, longitud_gps, referencia, 
            unidad_encargada, fecha_reporte, fecha_evento, estado, grupo
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW(), ?, 'PENDIENTE', ?)`;

    const [resOcurrencia] = await connection.query(sqlOcurrencia, [
      descripcion,
      hora_alerta || null,
      hora_llegada || null,
      hora_repliegue || null,
      id_lugar,
      id_usuario,
      id_modalidad || 126,
      id_origen || 3,
      id_tipop || 1,
      id_modalidadp || 1,
      latitud_gps || "0",
      longitud_gps || "0",
      referencia || "",
   unidad_encargada || null,
      fecha_evento,
      grupo || "1",
    ]);

    const id_nueva_ocu = resOcurrencia.insertId;

    // 2. INSERTAR DETALLE DE VEHÍCULOS (Igual que antes)
    if (
      vehiculos_detalle &&
      Array.isArray(vehiculos_detalle) &&
      vehiculos_detalle.length > 0
    ) {
      const values = vehiculos_detalle.map((v) => [
        id_nueva_ocu,
        v.id_tipo_vehiculo,
        v.id_unidad,
        v.tipo_asignacion || "MUNICIPAL",
        v.id_pnp || null,
      ]);
      await connection.query(
        `INSERT INTO ocurrencia_vehiculo_detalle (id_ocurrencia, id_tipo_vehiculo, id_unidad, tipo_asignacion, id_pnp) VALUES ?`,
        [values],
      );
    }

    // 3. PROCESAR FOTOS CON OPTIMIZACIÓN MÁXIMA (GRATIS)
    if (fotos && Array.isArray(fotos) && fotos.length > 0) {
      const uploadPromises = fotos
        .filter((f) => f && f.base64_data)
        .map((f) => {
          const fileStr = f.base64_data.startsWith("data:")
            ? f.base64_data
            : `data:image/jpeg;base64,${f.base64_data}`;

          return cloudinary.uploader.upload(fileStr, {
            folder: "serenazgo/ocurrencias",
            resource_type: "auto",
            // --- CAMBIOS PARA NO PAGAR ---
            transformation: [
              { width: 1080, crop: "limit" }, // Evita fotos gigantes
              { quality: "auto" }, // Compresión inteligente
              { fetch_format: "auto" }, // Formato WebP/ligero automático
            ],
          });
        });

      const uploadResults = await Promise.all(uploadPromises);
      uploadedPublicIds = uploadResults.map((r) => r.public_id);

      const photoValues = uploadResults.map((r) => [
        id_nueva_ocu,
        r.secure_url, // Esta URL ya vendrá optimizada por la transformación anterior
        r.public_id,
      ]);

      await connection.query(
        `INSERT INTO foto_ocurrencia_registro (id_ocurrencia, url_imagen, public_id) VALUES ?`,
        [photoValues],
      );
    }

    await connection.commit();
    res.status(201).json({ success: true, id: id_nueva_ocu });
  } catch (error) {
    if (connection) await connection.rollback();
    if (uploadedPublicIds.length > 0) {
      await cloudinary.api.delete_resources(uploadedPublicIds);
    }
    console.error("ERROR EN REGISTRO:", error);
    res.status(400).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});
app.get("/ocurrencias/listar/modvehi", async (req, res) => {
  let connection;
  try {
    connection = await db.getConnection();

    // Parámetros de paginación
    const page = parseInt(req.query.page) || 1;
    const limit = parseInt(req.query.limit) || 20;
    const offset = (page - 1) * limit;

    // Tu consulta SQL exacta
    const sql = `
           SELECT 
    o.id_ocurrencia,
    o.fecha_reporte,
     o.codigo_seguimiento,
    o.fecha_evento,
      o.hora_llegada,
    o.descripcion,
    o.unidad_encargada,
     o.referencia,
    -- Información de la Persona (Usuario que registra)
    p.documento_numero AS persona_dni,
    CONCAT(p.apellido_paterno, ' ', p.apellido_materno, ', ', p.nombres) AS persona_nombre_completo,

    -- Nombres de catálogos
    m.nombre AS modalidad_nombre,
    v.nombre_via AS via_nombre,
    c.numero_cuadra AS cuadra,
    tp.nombre AS tipo_patrullaje_nombre,
    mp.nombre AS mod_patrullaje_nombre,

    -- Ubicación formateada
    l.id_lugar AS value, 
    CONCAT(tv.abreviatura, ' ', v.nombre_via, ' CDRA. ', c.numero_cuadra) AS label,
    
    -- Subconsultas para fotos
    (SELECT COUNT(*) FROM foto_ocurrencia_registro f 
     WHERE f.id_ocurrencia = o.id_ocurrencia) as total_fotos,
    
    (SELECT url_imagen FROM foto_ocurrencia_registro f 
     WHERE f.id_ocurrencia = o.id_ocurrencia LIMIT 1) as foto_principal

FROM ocurrencia_registro o
-- Relación con Persona
LEFT JOIN usuarios_sistema us ON o.id_usuario = us.id_usuario -- Ajustar según el campo de relación en o
LEFT JOIN persona p ON us.id_persona = p.id_persona
-- Otros Joins existentes
LEFT JOIN cat_modalidad m ON o.id_modalidad = m.id
LEFT JOIN lugar l ON o.id_lugar = l.id_lugar
LEFT JOIN via v ON l.id_via = v.id_via
LEFT JOIN cuadra c ON l.id_cuadra = c.id_cuadra
LEFT JOIN tipo_via tv ON v.id_tipo_via = tv.id_tipo_via
LEFT JOIN tipo_patrullaje tp ON o.id_tipop = tp.id_tipop
LEFT JOIN modalidad_patrullaje mp ON o.id_modalidadp = mp.id_modalidadp

ORDER BY o.fecha_reporte DESC
LIMIT ? OFFSET ?; 
        `;

    const [rows] = await connection.query(sql, [limit, offset]);

    // Formateo para el componente TSX
    const respuesta = rows.map((item) => ({
      ...item,
      fecha_evento: item.fecha_evento
        ? new Date(item.fecha_evento).toISOString().split("T")[0]
        : "S/F",
      tiene_fotos: item.total_fotos > 0,
      // Convertimos la foto única en un array para que el componente no falle
      fotos: item.foto_principal ? [item.foto_principal] : [],
    }));

    res.json(respuesta);
  } catch (error) {
    console.error("ERROR:", error);
    res.status(500).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});

app.post("/ocurrencias/registrar/modvehib", async (req, res) => {
  let connection;
  try {
    connection = await db.getConnection();
    await connection.beginTransaction();

    const {
      id_usuario,
      id_lugar,
      id_modalidad,
      id_origen,
      id_camara,
      id_tipop,
      id_modalidadp,
      descripcion,
      hora_alerta,
      hora_llegada,
      hora_repliegue,
      latitud_gps,
      longitud_gps,
      nombre_punto_gps,
      referencia,
      unidad_encargada,
      fecha_evento,
      grupo,
      fotos,
    } = req.body;

    // 1. INSERTAR OCURRENCIA PRINCIPAL
    const sqlOcurrencia = `INSERT INTO ocurrencia_registro (
            descripcion, hora_alerta, hora_llegada, hora_repliegue, 
            id_lugar, id_usuario, id_modalidad, id_origen,
            id_tipop, id_modalidadp, 
            latitud_gps, longitud_gps, nombre_punto_gps, referencia, 
            unidad_encargada, fecha_reporte, fecha_evento, estado, grupo
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW(), ?, 'PENDIENTE', ?)`;

    const [resOcurrencia] = await connection.query(sqlOcurrencia, [
      descripcion,
      hora_alerta || null,
      hora_llegada || null,
      hora_repliegue || null,
      id_lugar,
      id_usuario,
      id_modalidad,
      id_origen,
      id_tipop || null,
      id_modalidadp || null,
      latitud_gps || 0,
      longitud_gps || 0,
      nombre_punto_gps || "",
      referencia || "",
   unidad_encargada || null,
      fecha_evento,
      grupo,
    ]);

    const id_nueva_ocurrencia = resOcurrencia.insertId;

    // 2. INSERTAR DETALLE DE CÁMARAS (Lógica exitosa integrada)
    if (id_camara) {
      // Normalizar: convertir a array de strings limpios
      const idsCamaras =
        typeof id_camara === "string"
          ? id_camara.split(",").map((id) => id.trim())
          : Array.isArray(id_camara)
            ? id_camara
            : [id_camara];

      const sqlDetalleCamara =
        "INSERT INTO detalle_camara_ocurrencia (id_ocurrencia, id_camara) VALUES (?, ?)";

      for (const id of idsCamaras) {
        // Solo inserta si el ID no está vacío y es un número válido
        if (id && !isNaN(parseInt(id))) {
          await connection.query(sqlDetalleCamara, [id_nueva_ocurrencia, id]);
        }
      }
      console.log(
        `✅ Detalle de cámaras vinculado para Ocurrencia ID: ${id_nueva_ocurrencia}`,
      );
    }

    // 3. PROCESAR FOTOS (Cloudinary)
    if (fotos && Array.isArray(fotos) && fotos.length > 0) {
      const uploadPromises = fotos
        .filter((f) => f && f.base64_data)
        .map((f) =>
          cloudinary.uploader.upload(f.base64_data, {
            folder: "serenazgo/ocurrencias",
            resource_type: "auto",
          }),
        );

      const uploadResults = await Promise.all(uploadPromises);
      const photoValues = uploadResults.map((r) => [
        id_nueva_ocurrencia,
        r.secure_url,
        r.public_id,
      ]);

      await connection.query(
        "INSERT INTO foto_ocurrencia_registro (id_ocurrencia, url_imagen, public_id) VALUES ?",
        [photoValues],
      );
    }

    await connection.commit();
    res.status(201).json({ success: true, id: id_nueva_ocurrencia });
  } catch (error) {
    if (connection) await connection.rollback();
    console.error("🔴 ERROR EN REGISTRO:", error.message);
    res.status(400).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});
app.post("/ocurrencias/registrar/modvehirender", async (req, res) => {
  let connection;
  let uploadedPublicIds = []; // Control de limpieza

  try {
    connection = await db.getConnection();
    await connection.beginTransaction();

    const {
      id_usuario,
      id_lugar,
      id_modalidad,
      id_origen,
      id_tipop,
      id_modalidadp,
      descripcion,
      hora_alerta,
      hora_llegada,
      hora_repliegue,
      latitud_gps,
      longitud_gps,
      nombre_punto_gps,
      referencia,
      unidad_encargada,
      fecha_evento,
      grupo,
      fotos,
      vehiculos_detalle,
    } = req.body;

    // 1. INSERTAR CABECERA DE OCURRENCIA
    const sqlOcurrencia = `INSERT INTO ocurrencia_registro (
            descripcion, hora_alerta, hora_llegada, hora_repliegue, 
            id_lugar, id_usuario, id_modalidad, id_origen,
            id_tipop, id_modalidadp, 
            latitud_gps, longitud_gps, nombre_punto_gps, referencia, 
            unidad_encargada, fecha_reporte, fecha_evento, estado, grupo
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW(), ?, 'PENDIENTE', ?)`;

    const [resOcurrencia] = await connection.query(sqlOcurrencia, [
      descripcion,
      hora_alerta || null,
      hora_llegada || null,
      hora_repliegue || null,
      id_lugar,
      id_usuario,
      id_modalidad,
      id_origen,
      id_tipop || 1,
      id_modalidadp || 1,
      latitud_gps || 0,
      longitud_gps || 0,
      nombre_punto_gps || "",
      referencia || "",
   unidad_encargada || null,
      fecha_evento,
      grupo,
    ]);

    const id_nueva_ocurrencia = resOcurrencia.insertId;

    // 2. INSERTAR DETALLE DE VEHÍCULOS
    if (
      vehiculos_detalle &&
      Array.isArray(vehiculos_detalle) &&
      vehiculos_detalle.length > 0
    ) {
      const values = vehiculos_detalle.map((v) => [
        id_nueva_ocurrencia,
        v.id_tipo_vehiculo,
        v.id_unidad,
        v.tipo_asignacion || "MUNICIPAL",
        v.id_pnp || null,
      ]);
      await connection.query(
        `INSERT INTO ocurrencia_vehiculo_detalle (id_ocurrencia, id_tipo_vehiculo, id_unidad, tipo_asignacion, id_pnp) VALUES ?`,
        [values],
      );
    }

    // 3. PROCESAR FOTOS USANDO EL UPLOAD PRESET (RENDERIZADO AUTOMÁTICO)
    if (fotos && Array.isArray(fotos) && fotos.length > 0) {
      const uploadPromises = fotos
        .filter((f) => f && f.base64_data)
        .map((f) => {
          const fileStr = f.base64_data.startsWith("data:")
            ? f.base64_data
            : `data:image/jpeg;base64,${f.base64_data}`;

          // Usamos el preset 'sasas' que configuraste con c_scale,w_1000/q_60
          return cloudinary.uploader.upload(fileStr, {
            upload_preset: "renderizado",
          });
        });

      const uploadResults = await Promise.all(uploadPromises);
      uploadedPublicIds = uploadResults.map((r) => r.public_id);

      const photoValues = uploadResults.map((r) => [
        id_nueva_ocurrencia,
        r.secure_url,
        r.public_id,
      ]);

      await connection.query(
        "INSERT INTO foto_ocurrencia_registro (id_ocurrencia, url_imagen, public_id) VALUES ?",
        [photoValues],
      );
    }

    await connection.commit();
    res.status(201).json({ success: true, id: id_nueva_ocurrencia });
  } catch (error) {
    if (connection) await connection.rollback();

    // LIMPIEZA: Si la base de datos falla, borramos de Cloudinary para no desperdiciar créditos
    if (uploadedPublicIds.length > 0) {
      await cloudinary.api.delete_resources(uploadedPublicIds);
    }

    console.error("ERROR REGISTRO:", error);
    res.status(400).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});
// GET: Listar todas las ocurrencias con sus nombres de catálogo
app.get("/ocurrencias/listar/modvehis", async (req, res) => {
  let connection;
  try {
    connection = await db.getConnection();

    // Parámetros de paginación
    const page = parseInt(req.query.page) || 1;
    const limit = parseInt(req.query.limit) || 20;
    const offset = (page - 1) * limit;

    // Tu consulta SQL exacta
    const sql = `
           SELECT 
    o.id_ocurrencia,
    o.fecha_reporte,
     o.codigo_seguimiento,
    o.fecha_evento,
      o.hora_llegada,
    o.descripcion,
    o.unidad_encargada,
     o.referencia,
    -- Información de la Persona (Usuario que registra)
    p.documento_numero AS persona_dni,
    CONCAT(p.apellido_paterno, ' ', p.apellido_materno, ', ', p.nombres) AS persona_nombre_completo,

    -- Nombres de catálogos
    m.nombre AS modalidad_nombre,
    v.nombre_via AS via_nombre,
    c.numero_cuadra AS cuadra,
    tp.nombre AS tipo_patrullaje_nombre,
    mp.nombre AS mod_patrullaje_nombre,

    -- Ubicación formateada
    l.id_lugar AS value, 
    CONCAT(tv.abreviatura, ' ', v.nombre_via, ' CDRA. ', c.numero_cuadra) AS label,
    
    -- Subconsultas para fotos
    (SELECT COUNT(*) FROM foto_ocurrencia_registro f 
     WHERE f.id_ocurrencia = o.id_ocurrencia) as total_fotos,
    
    (SELECT url_imagen FROM foto_ocurrencia_registro f 
     WHERE f.id_ocurrencia = o.id_ocurrencia LIMIT 1) as foto_principal

FROM ocurrencia_registro o
-- Relación con Persona
LEFT JOIN usuarios_sistema us ON o.id_usuario = us.id_usuario -- Ajustar según el campo de relación en o
LEFT JOIN persona p ON us.id_persona = p.id_persona
-- Otros Joins existentes
LEFT JOIN cat_modalidad m ON o.id_modalidad = m.id
LEFT JOIN lugar l ON o.id_lugar = l.id_lugar
LEFT JOIN via v ON l.id_via = v.id_via
LEFT JOIN cuadra c ON l.id_cuadra = c.id_cuadra
LEFT JOIN tipo_via tv ON v.id_tipo_via = tv.id_tipo_via
LEFT JOIN tipo_patrullaje tp ON o.id_tipop = tp.id_tipop
LEFT JOIN modalidad_patrullaje mp ON o.id_modalidadp = mp.id_modalidadp

ORDER BY o.fecha_reporte DESC;
        `;

    const [rows] = await connection.query(sql, [limit, offset]);

    // Formateo para el componente TSX
    const respuesta = rows.map((item) => ({
      ...item,
      fecha_evento: item.fecha_evento
        ? new Date(item.fecha_evento).toISOString().split("T")[0]
        : "S/F",
      tiene_fotos: item.total_fotos > 0,
      // Convertimos la foto única en un array para que el componente no falle
      fotos: item.foto_principal ? [item.foto_principal] : [],
    }));

    res.json(respuesta);
  } catch (error) {
    console.error("ERROR:", error);
    res.status(500).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});
app.post("/ocurrencias/registrar/modvehicheck", async (req, res) => {
  let connection;
  try {
    console.log("📩 PETICIÓN RECIBIDA:", req.body.id_camara);

    const {
      id_usuario,
      id_lugar,
      id_modalidad,
      id_origen,
      id_camara,
      id_tipop,
      id_modalidadp,
      descripcion,
      hora_alerta,
      hora_llegada,
      hora_repliegue,
      latitud_gps,
      longitud_gps,
      nombre_punto_gps,
      referencia,
      unidad_encargada,
      fecha_evento,
      grupo,
      fotos,
      vehiculos_detalle,
    } = req.body;

    connection = await db.getConnection();
    await connection.beginTransaction();

    // 1. INSERTAR OCURRENCIA PRINCIPAL
    const sqlOcurrencia = `INSERT INTO ocurrencia_registro (
            descripcion, hora_alerta, hora_llegada, hora_repliegue, 
            id_lugar, id_usuario, id_modalidad, id_origen,
            id_tipop, id_modalidadp, latitud_gps, longitud_gps, 
            nombre_punto_gps, referencia, unidad_encargada, 
            fecha_reporte, fecha_evento, estado, grupo
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW(), ?, 'PENDIENTE', ?)`;

    const [resOcurrencia] = await connection.query(sqlOcurrencia, [
      descripcion,
      hora_alerta || null,
      hora_llegada || null,
      hora_repliegue || null,
      id_lugar,
      id_usuario,
      id_modalidad,
      id_origen,
      id_tipop || null,
      id_modalidadp || null,
      latitud_gps || 0,
      longitud_gps || 0,
      nombre_punto_gps || "",
      referencia || "",
   unidad_encargada || null,
      fecha_evento,
      grupo,
    ]);

    const id_nueva_ocurrencia = resOcurrencia.insertId;

    // 2. INSERTAR DETALLE DE CÁMARAS
    if (id_camara) {
      let idsFinales = [];
      if (typeof id_camara === "string" && id_camara.length > 0) {
        idsFinales = id_camara.split(",").map((id) => parseInt(id.trim()));
      } else if (Array.isArray(id_camara)) {
        idsFinales = id_camara.map((id) => parseInt(id));
      }

      const idsLimpios = idsFinales.filter((id) => !isNaN(id));

      if (idsLimpios.length > 0) {
        const valuesCamara = idsLimpios.map((camId) => [
          id_nueva_ocurrencia,
          camId,
        ]);
        await connection.query(
          "INSERT INTO detalle_camara_ocurrencia (id_ocurrencia, id_camara) VALUES ?",
          [valuesCamara],
        );
        console.log(`✅ ${idsLimpios.length} cámaras vinculadas.`);
      }
    }

    // 3. INSERTAR VEHÍCULOS
    if (vehiculos_detalle && vehiculos_detalle.length > 0) {
      const valuesV = vehiculos_detalle.map((v) => [
        id_nueva_ocurrencia,
        v.id_tipo_vehiculo,
        v.id_unidad,
        v.tipo_asignacion,
        v.id_pnp,
      ]);
      await connection.query(
        `INSERT INTO ocurrencia_vehiculo_detalle (id_ocurrencia, id_tipo_vehiculo, id_unidad, tipo_asignacion, id_pnp) VALUES ?`,
        [valuesV],
      );
    }

    await connection.commit();
    res.status(201).json({ success: true, id: id_nueva_ocurrencia });
  } catch (error) {
    if (connection) await connection.rollback();
    console.error("🔴 ERROR:", error.message);
    res.status(400).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});
app.post("/ocurrencias/registrar/modvehi2", async (req, res) => {
  let connection;
  try {
    console.log("📩 PETICIÓN RECIBIDA:", req.body);

    const {
      id_usuario,
      id_lugar,
      id_modalidad,
      id_origen,
      id_camara,
      id_tipop,
      id_modalidadp,
      descripcion,
      hora_alerta,
      hora_llegada,
      hora_repliegue,
      latitud_gps,
      longitud_gps,
      nombre_punto_gps,
      referencia,
      unidad_encargada,
      fecha_evento,
      grupo,
      fotos,
      vehiculos_detalle,
      id_personal_ids, // Array de IDs de personal de apoyo
    } = req.body;

    connection = await db.getConnection();
    await connection.beginTransaction();

    // 1. INSERTAR OCURRENCIA PRINCIPAL
    const sqlOcurrencia = `INSERT INTO ocurrencia_registro (
            descripcion, hora_alerta, hora_llegada, hora_repliegue, 
            id_lugar, id_usuario, id_modalidad, id_origen,
            id_tipop, id_modalidadp, latitud_gps, longitud_gps, 
            nombre_punto_gps, referencia, unidad_encargada, 
            fecha_reporte, fecha_evento, estado, grupo
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW(), ?, 'PENDIENTE', ?)`;

    const [resOcurrencia] = await connection.query(sqlOcurrencia, [
      descripcion,
      hora_alerta || null,
      hora_llegada || null,
      hora_repliegue || null,
      id_lugar,
      id_usuario,
      id_modalidad,
      id_origen,
      id_tipop || null,
      id_modalidadp || null,
      latitud_gps || 0,
      longitud_gps || 0,
      nombre_punto_gps || "",
      referencia || "",
   unidad_encargada || null,
      fecha_evento,
      grupo,
    ]);

    const id_nueva_ocurrencia = resOcurrencia.insertId;

    // 2. INSERTAR DETALLE DE CÁMARAS
    if (id_camara) {
      let idsCam = Array.isArray(id_camara)
        ? id_camara
        : typeof id_camara === "string"
          ? id_camara.split(",")
          : [];
      const idsCamLimpios = idsCam
        .map((id) => parseInt(id))
        .filter((id) => !isNaN(id));

      if (idsCamLimpios.length > 0) {
        const valuesCamara = idsCamLimpios.map((camId) => [
          id_nueva_ocurrencia,
          camId,
        ]);
        await connection.query(
          "INSERT INTO detalle_camara_ocurrencia (id_ocurrencia, id_camara) VALUES ?",
          [valuesCamara],
        );
      }
    }

    // 3. INSERTAR PERSONAL DE APOYO (personal_ocurrencia)
    if (id_personal_ids) {
      let idsPers = Array.isArray(id_personal_ids)
        ? id_personal_ids
        : typeof id_personal_ids === "string"
          ? id_personal_ids.split(",")
          : [];
      const idsPersLimpios = idsPers
        .map((id) => parseInt(id))
        .filter((id) => !isNaN(id));

      if (idsPersLimpios.length > 0) {
        // Según tu consulta: id_ocurrencia es el 2do campo e id_persona el 3ero
        const valuesPersonal = idsPersLimpios.map((persId) => [
          id_nueva_ocurrencia,
          persId,
        ]);
        await connection.query(
          "INSERT INTO personal_ocurrencia (id_ocurrencia, id_persona) VALUES ?",
          [valuesPersonal],
        );
        console.log(`✅ ${idsPersLimpios.length} agentes vinculados.`);
      }
    }

    // 4. INSERTAR VEHÍCULOS
    if (vehiculos_detalle && vehiculos_detalle.length > 0) {
      const valuesV = vehiculos_detalle.map((v) => [
        id_nueva_ocurrencia,
        v.id_tipo_vehiculo,
        v.id_unidad,
        v.tipo_asignacion,
        v.id_pnp,
      ]);
      await connection.query(
        `INSERT INTO ocurrencia_vehiculo_detalle (id_ocurrencia, id_tipo_vehiculo, id_unidad, tipo_asignacion, id_pnp) VALUES ?`,
        [valuesV],
      );
    }

    // 5. INSERTAR FOTOS (Restaurado)
    // 3. PROCESAR FOTOS USANDO EL UPLOAD PRESET (RENDERIZADO AUTOMÁTICO)
    if (fotos && Array.isArray(fotos) && fotos.length > 0) {
      const uploadPromises = fotos
        .filter((f) => f && f.base64_data)
        .map((f) => {
          const fileStr = f.base64_data.startsWith("data:")
            ? f.base64_data
            : `data:image/jpeg;base64,${f.base64_data}`;

          // Usamos el preset 'sasas' que configuraste con c_scale,w_1000/q_60
          return cloudinary.uploader.upload(fileStr, {
            upload_preset: "renderizado",
          });
        });

      const uploadResults = await Promise.all(uploadPromises);
      uploadedPublicIds = uploadResults.map((r) => r.public_id);

      const photoValues = uploadResults.map((r) => [
        id_nueva_ocurrencia,
        r.secure_url,
        r.public_id,
      ]);

      await connection.query(
        "INSERT INTO foto_ocurrencia_registro (id_ocurrencia, url_imagen, public_id) VALUES ?",
        [photoValues],
      );
    }
    await connection.commit();
    res.status(201).json({ success: true, id: id_nueva_ocurrencia });
  } catch (error) {
    if (connection) await connection.rollback();
    console.error("🔴 ERROR:", error.message);
    res.status(400).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});

app.post("/ocurrencias/registrar/modvehi", async (req, res) => {
  let connection;
  try {
    const logData = {
      ...req.body,
      fotos: req.body.fotos
        ? `[${req.body.fotos.length} fotos recibidas en base64]`
        : [],
    };
    console.log("📩 PETICIÓN RECIBIDA:", req.body);

    const {
      id_usuario,
      id_lugar,
      id_modalidad,
      id_origen,
      id_camara,
      id_tipop,
      id_modalidadp,
      descripcion,
      hora_alerta,
      hora_llegada,
      hora_repliegue,
      latitud_gps,
      longitud_gps,
      nombre_punto_gps,
      referencia,
      unidad_encargada,
      fecha_evento,
      grupo,
      fotos,
      vehiculos_detalle,
      id_personal_ids, // Array de IDs de personal de apoyo
      detalle_llamada, // Objeto: { numero, nombre }
      agresores_detalle, // Array de objetos
      victimas_detalle, // Array de objetos
    } = req.body;

    connection = await db.getConnection();
    await connection.beginTransaction();

    // 1. INSERTAR OCURRENCIA PRINCIPAL
    const sqlOcurrencia = `INSERT INTO ocurrencia_registro (
            descripcion, hora_alerta, hora_llegada, hora_repliegue, 
            id_lugar, id_usuario, id_modalidad, id_origen,
            id_tipop, id_modalidadp, latitud_gps, longitud_gps, 
            nombre_punto_gps, referencia, unidad_encargada, 
            fecha_reporte, fecha_evento, estado, grupo
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW(), ?, 'PENDIENTE', ?)`;

    const [resOcurrencia] = await connection.query(sqlOcurrencia, [
      descripcion,
      hora_alerta || null,
      hora_llegada || null,
      hora_repliegue || null,
      id_lugar,
      id_usuario,
      id_modalidad,
      id_origen,
      id_tipop || null,
      id_modalidadp || null,
      latitud_gps || 0,
      longitud_gps || 0,
      nombre_punto_gps || "",
      referencia || "",
   unidad_encargada || null,
      fecha_evento,
      grupo,
    ]);

    const id_nueva_ocurrencia = resOcurrencia.insertId;

    // 2. INSERTAR DETALLE DE CÁMARAS
    if (id_camara) {
      let idsCam = Array.isArray(id_camara)
        ? id_camara
        : typeof id_camara === "string"
          ? id_camara.split(",")
          : [];
      const idsCamLimpios = idsCam
        .map((id) => parseInt(id))
        .filter((id) => !isNaN(id));

      if (idsCamLimpios.length > 0) {
        const valuesCamara = idsCamLimpios.map((camId) => [
          id_nueva_ocurrencia,
          camId,
        ]);
        await connection.query(
          "INSERT INTO detalle_camara_ocurrencia (id_ocurrencia, id_camara) VALUES ?",
          [valuesCamara],
        );
      }
    }

    // 3. INSERTAR PERSONAL DE APOYO (personal_ocurrencia)
    if (id_personal_ids) {
      let idsPers = Array.isArray(id_personal_ids)
        ? id_personal_ids
        : typeof id_personal_ids === "string"
          ? id_personal_ids.split(",")
          : [];
      const idsPersLimpios = idsPers
        .map((id) => parseInt(id))
        .filter((id) => !isNaN(id));

      if (idsPersLimpios.length > 0) {
        // Según tu consulta: id_ocurrencia es el 2do campo e id_persona el 3ero
        const valuesPersonal = idsPersLimpios.map((persId) => [
          id_nueva_ocurrencia,
          persId,
        ]);
        await connection.query(
          "INSERT INTO personal_ocurrencia (id_ocurrencia, id_persona) VALUES ?",
          [valuesPersonal],
        );
        console.log(`✅ ${idsPersLimpios.length} agentes vinculados.`);
      }
    }

    // 4. INSERTAR VEHÍCULOS
    if (vehiculos_detalle && vehiculos_detalle.length > 0) {
      const valuesV = vehiculos_detalle.map((v) => [
        id_nueva_ocurrencia,
        v.id_tipo_vehiculo,
        v.id_unidad,
        v.tipo_asignacion,
        v.id_pnp,
      ]);
      await connection.query(
        `INSERT INTO ocurrencia_vehiculo_detalle (id_ocurrencia, id_tipo_vehiculo, id_unidad, tipo_asignacion, id_pnp) VALUES ?`,
        [valuesV],
      );
    }

    // 5. INSERTAR FOTOS (Restaurado)
    // 3. PROCESAR FOTOS USANDO EL UPLOAD PRESET (RENDERIZADO AUTOMÁTICO)
    if (fotos && Array.isArray(fotos) && fotos.length > 0) {
      const uploadPromises = fotos
        .filter((f) => f && f.base64_data)
        .map((f) => {
          const fileStr = f.base64_data.startsWith("data:")
            ? f.base64_data
            : `data:image/jpeg;base64,${f.base64_data}`;

          return cloudinary.uploader
            .upload(fileStr, {
              upload_preset: "renderizado",
              chunk_size: 6000000, // <--- Sube en bloques de 6MB si el archivo es muy grande
            })
            .catch((err) => {
              console.error(
                "Error subiendo una foto individual a Cloudinary:",
                err,
              );
              return null; // Evita que Promise.all falle por completo
            });
        });

      const uploadResultsRaw = await Promise.all(uploadPromises);
      // Filtramos las subidas que hayan fallado con éxito
      const uploadResults = uploadResultsRaw.filter((r) => r !== null);

      if (uploadResults.length > 0) {
        uploadedPublicIds = uploadResults.map((r) => r.public_id);

        const photoValues = uploadResults.map((r) => [
          id_nueva_ocurrencia,
          r.secure_url,
          r.public_id,
        ]);

        await connection.query(
          "INSERT INTO foto_ocurrencia_registro (id_ocurrencia, url_imagen, public_id) VALUES ?",
          [photoValues],
        );
      }
    }
    // 6. INSERTAR DETALLE DE LLAMADA
    if (detalle_llamada && detalle_llamada.numero_telefono) {
      await connection.query(
        "INSERT INTO detalle_llamada_ocurrencia (id_ocurrencia, numero_telefono, nombre_informante) VALUES (?, ?, ?)",
        [
          id_nueva_ocurrencia,
          detalle_llamada.numero_telefono,
          detalle_llamada.nombre_informante || "Anónimo",
        ],
      );
    }

    // 7. INSERTAR DETALLE DE AGRESORES
    if (
      agresores_detalle &&
      Array.isArray(agresores_detalle) &&
      agresores_detalle.length > 0
    ) {
      const valuesAgresores = agresores_detalle.map((a) => [
        id_nueva_ocurrencia,
        a.nombre_agresor || "N.N.",
        a.id_tipo_vehiculo || null,
        a.placa_agresor || null,
      ]);
      await connection.query(
        "INSERT INTO detalle_agresores_ocurrencia (id_ocurrencia, nombre_agresor, id_tipo_vehiculo, placa_agresor) VALUES ?",
        [valuesAgresores],
      );
    }

    // 8. INSERTAR DETALLE DE VÍCTIMAS
    if (
      victimas_detalle &&
      Array.isArray(victimas_detalle) &&
      victimas_detalle.length > 0
    ) {
      const valuesVictimas = victimas_detalle.map((v) => [
        id_nueva_ocurrencia,
        v.nombre_victima || "N.N.",
        v.id_tipo_vehiculo || null,
        v.placa_victima || null,
        v.id_relacion_v || null,
      ]);
      await connection.query(
        "INSERT INTO detalle_victimas_ocurrencia (id_ocurrencia, nombre_victima, id_tipo_vehiculo, placa_victima, id_relacion_v) VALUES ?",
        [valuesVictimas],
      );
    }
    await connection.commit();
    res.status(201).json({ success: true, id: id_nueva_ocurrencia });
  } catch (error) {
    if (connection) await connection.rollback();
    console.error("🔴 ERROR:", error.message);
    res.status(400).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});
// 1007
app.put("/ocurrencias/editarseg/:id_ocurrencia", async (req, res) => {
  let connection;
  try {
    const { id_ocurrencia } = req.params;
    const {
      hora_alerta,
      hora_llegada,
      hora_repliegue,
      nombre_lugar,
      referencia,
      ocurrencia_descripcion,
    } = req.body;

    connection = await db.getConnection();

    // Actualizamos solo los campos que mostraste en tu modal de edición
    const sqlUpdate = `
            UPDATE ocurrencia_registro 
            SET hora_alerta = ?, 
                hora_llegada = ?, 
                hora_repliegue = ?, 
                referencia = ?, 
                descripcion = ?
            WHERE id_ocurrencia = ?`;

    await connection.query(sqlUpdate, [
      hora_alerta,
      hora_llegada,
      hora_repliegue,
      referencia,
      ocurrencia_descripcion,
      id_ocurrencia,
    ]);

    // Nota: Si también quieres actualizar el 'nombre_lugar',
    // deberías tener una lógica para buscar el ID del lugar o actualizar una tabla relacionada.

    res
      .status(200)
      .json({ success: true, message: "Actualizado correctamente" });
  } catch (error) {
    console.error("🔴 ERROR AL EDITAR:", error.message);
    res.status(400).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});

app.put("/ocurrencias/editarseg3/:id_ocurrencia", async (req, res) => {
  let connection;
  try {
    const { id_ocurrencia } = req.params;
    const {
      fecha_evento,
      nombre_lugar, // Recibimos el texto del select desde el frontend
      hora_alerta,
      hora_llegada,
      hora_repliegue,
      referencia,
      ocurrencia_descripcion,
      lista_fotos,
    } = req.body;

    connection = await db.getConnection();
    await connection.beginTransaction();

    // Actualizamos usando un subquery para obtener el id_lugar de la otra tabla dinámicamente
    const sqlUpdate = `
            UPDATE ocurrencia_registro 
            SET fecha_evento = ?,
                id_lugar = (SELECT id_lugar FROM lugar WHERE nombre_lugar = ? LIMIT 1),
                hora_alerta = ?, 
                hora_llegada = ?, 
                hora_repliegue = ?, 
                referencia = ?, 
                descripcion = ?
            WHERE id_ocurrencia = ?`;

    await connection.query(sqlUpdate, [
      fecha_evento,
      nombre_lugar, // Se usa aquí para buscar el id en la tabla 'lugar'
      hora_alerta,
      hora_llegada,
      hora_repliegue,
      referencia,
      ocurrencia_descripcion,
      id_ocurrencia,
    ]);

    // Sincronización de fotos (se mantiene igual)
    if (Array.isArray(lista_fotos)) {
      await connection.query(
        `DELETE FROM foto_ocurrencia_registro WHERE id_ocurrencia = ?`,
        [id_ocurrencia],
      );

      if (lista_fotos.length > 0) {
        const values = lista_fotos.map((foto) => {
          const url =
            typeof foto === "string" ? foto : foto.url_imagen || foto.url;
          const publicId = foto.public_id || null;
          return [id_ocurrencia, url, publicId];
        });

        const sqlInsertFotos = `
                    INSERT INTO foto_ocurrencia_registro (id_ocurrencia, url_imagen, public_id) 
                    VALUES ?`;

        await connection.query(sqlInsertFotos, [values]);
      }
    }

    await connection.commit();
    res
      .status(200)
      .json({ success: true, message: "Actualizado correctamente" });
  } catch (error) {
    if (connection) await connection.rollback();
    console.error("🔴 ERROR AL EDITAR OCURRENCIA:", error.message);
    res.status(400).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});

app.put("/ocurrencias/editar/:id_ocurrencia", async (req, res) => {
  let connection;
  const keysSubidasR2 = [];

  try {
    const {
      fecha_evento,
      nombre_lugar,
      value: idLugarFrontend,
      id_lugar: idLugarBody,
      id_modalidad,
      turno,
      hora_alerta,
      hora_llegada,
      hora_repliegue,
      referencia,
      ocurrencia_descripcion,
      lista_fotos,
    } = req.body || {};
    const { id_ocurrencia } = req.params;

    const idLugarRaw = idLugarBody ?? idLugarFrontend;
    const idLugarDirecto =
      idLugarRaw !== undefined && idLugarRaw !== null && String(idLugarRaw).trim() !== ""
        ? Number(idLugarRaw) || null
        : null;

    const idModalidadFinal =
      id_modalidad !== undefined && id_modalidad !== null && String(id_modalidad).trim() !== ""
        ? Number(id_modalidad)
        : null;
    const turnoFinal = ["M", "T", "N"].includes(String(turno || "").trim().toUpperCase())
      ? String(turno).trim().toUpperCase()
      : null;

    if (id_modalidad !== undefined && idModalidadFinal !== null && Number.isNaN(idModalidadFinal)) {
      return res.status(400).json({ success: false, error: "Modalidad inválida." });
    }

    // Procesar fotos base64 ANTES de abrir la transacción MySQL
    const valoresFotos = [];
    if (Array.isArray(lista_fotos)) {
      const { anio, mes } = obtenerFechaHoraPeru();

      for (const [idx, foto] of lista_fotos.entries()) {
        let urlImagen = typeof foto === "string" ? foto : foto?.url_imagen || foto?.url;
        let publicId = foto?.public_id || null;

        if (!urlImagen || urlImagen === "null") continue;

        if (urlImagen.startsWith("data:image")) {
          try {
            const base64Clean = urlImagen.replace(/^data:image\/[a-zA-Z0-9+.-]+;base64,/, "");
            const bufferOriginal = Buffer.from(base64Clean, "base64");

            const bufferOptimizado = await sharp(bufferOriginal)
              .rotate()
              .resize({ width: 1200, withoutEnlargement: true })
              .jpeg({ quality: 75 })
              .toBuffer();

            const timestamp = Date.now();
            const randomId = crypto.randomBytes(4).toString("hex");
            const nombreArchivo = `ocurrencias/${anio}/${mes}/${id_ocurrencia}_edit_${idx}_${timestamp}_${randomId}.jpg`;

            await r2Client.send(
              new PutObjectCommand({
                Bucket: BUCKET_NAME,
                Key: nombreArchivo,
                Body: bufferOptimizado,
                ContentType: "image/jpeg",
              })
            );

            keysSubidasR2.push(nombreArchivo);
            urlImagen = `${PUBLIC_DOMAIN}/${nombreArchivo}`;
            publicId = nombreArchivo;
          } catch (errSharp) {
            console.error(`🔴 Error procesando imagen [${idx}]:`, errSharp.message);
            continue;
          }
        } else {
          urlImagen = urlImagen.split("?")[0];
          if (!publicId && PUBLIC_DOMAIN && urlImagen.includes(PUBLIC_DOMAIN)) {
            publicId = urlImagen.replace(`${PUBLIC_DOMAIN}/`, "");
          }
        }

        valoresFotos.push([id_ocurrencia, urlImagen, publicId]);
      }
    }

    connection = await db.getConnection();
    await connection.beginTransaction();

    const nombreLugarLimpio =
      nombre_lugar !== undefined && nombre_lugar !== null && String(nombre_lugar).trim() !== ""
        ? String(nombre_lugar).trim()
        : null;

    await connection.query(
      `UPDATE ocurrencia_registro 
       SET fecha_evento = COALESCE(?, fecha_evento),
           id_lugar = COALESCE(
             ?,
             (SELECT id_lugar FROM lugar WHERE LOWER(TRIM(nombre_lugar)) = LOWER(TRIM(?)) LIMIT 1),
             id_lugar
           ),
           id_modalidad = COALESCE(?, id_modalidad),
           id_modalidad_inicial = COALESCE(?, id_modalidad_inicial),
           turno = COALESCE(?, turno),
           hora_alerta = ?, 
           hora_llegada = ?, 
           hora_repliegue = ?, 
           referencia = ?, 
           descripcion = ?
       WHERE id_ocurrencia = ?`,
      [
        fecha_evento ? String(fecha_evento).split("T")[0] : null,
        idLugarDirecto,
        nombreLugarLimpio,
        idModalidadFinal,
        idModalidadFinal,
        turnoFinal,
        hora_alerta || null,
        hora_llegada || null,
        hora_repliegue || null,
        referencia || "",
        ocurrencia_descripcion || "",
        id_ocurrencia,
      ]
    );

    if (Array.isArray(lista_fotos)) {
      await connection.query("DELETE FROM foto_ocurrencia_registro WHERE id_ocurrencia = ?", [
        id_ocurrencia,
      ]);

      if (valoresFotos.length > 0) {
        await connection.query(
          "INSERT INTO foto_ocurrencia_registro (id_ocurrencia, url_imagen, public_id) VALUES ?",
          [valoresFotos]
        );
      }
    }

    await connection.commit();
    ocurrenciasCacheVersion++;

    res.status(200).json({
      success: true,
      message: "Ocurrencia y fotos actualizadas correctamente",
    });
  } catch (error) {
    if (connection) {
      try {
        await connection.rollback();
      } catch (_) {}
    }
    for (const key of keysSubidasR2) {
      r2Client.send(new DeleteObjectCommand({ Bucket: BUCKET_NAME, Key: key })).catch(() => {});
    }
    console.error("🔴 ERROR AL EDITAR OCURRENCIA:", error.message);
    res.status(500).json({ success: false, error: "No se pudo actualizar el registro." });
  } finally {
    if (connection) connection.release();
  }
});
app.get("/catalogos/completo/unificadov", async (req, res) => {
  const { tipoLugar, idTipoP } = req.query;

  // Soporta comas o parámetros repetidos (?tipoLugar=7,8,9,10 o ?tipoLugar=7&tipoLugar=8)
  const idsTipoLugar = tipoLugar
    ? (Array.isArray(tipoLugar) ? tipoLugar.join(",") : String(tipoLugar))
        .split(",")
        .map((n) => parseInt(n.trim(), 10))
        .filter((n) => !Number.isNaN(n))
    : [];

  const idsTipoP = idTipoP
    ? (Array.isArray(idTipoP) ? idTipoP.join(",") : String(idTipoP))
        .split(",")
        .map((n) => parseInt(n.trim(), 10))
        .filter((n) => !Number.isNaN(n))
    : [];

  const cacheKey = `cat_unif_${idsTipoLugar.join(",") || "all"}_${idsTipoP.join(",") || "all"}`;

  try {
    const data = await obtenerConCache(cacheKey, async () => {
      const queries = [
        db.query("SELECT id AS value, nombre AS label FROM cat_modalidad ORDER BY nombre"),
        db.query(`
          SELECT u.id_usuario AS value, 
            CONCAT(p.apellido_paterno, ' ', p.apellido_materno, ', ', p.nombres) AS label 
          FROM usuarios_sistema u 
          INNER JOIN persona p ON u.id_usuario = p.id_persona
          WHERE p.estado_laboral = 'ACTIVO'
          ORDER BY p.apellido_paterno, p.nombres
        `),
        db.query("SELECT id_origen AS value, descripcion AS label FROM origen ORDER BY descripcion"),
        db.query('SELECT id_camara AS value, CONCAT(codigo_camara, " - ", nombre_camara) AS label FROM camara WHERE estado = 1 ORDER BY codigo_camara ASC'),
        idsTipoP.length > 0
          ? db.query("SELECT id_tipop AS value, nombre AS label FROM tipo_patrullaje WHERE id_tipop IN (?)", [idsTipoP])
          : db.query("SELECT id_tipop AS value, nombre AS label FROM tipo_patrullaje ORDER BY nombre"),
        db.query("SELECT id_modalidadp AS value, nombre AS label FROM modalidad_patrullaje ORDER BY nombre"),
      db.query("SELECT id_tipo_via AS value, abreviatura AS label FROM tipo_via WHERE id_tipo_via NOT IN (11, 13) AND (estado = 1 OR estado IS NULL) ORDER BY abreviatura ASC"),
        db.query(`
          SELECT 
            id_persona AS value, 
            CONCAT(apellido_paterno, ' ', apellido_materno, ', ', nombres) AS label,
            documento_numero, cargo_operativo, foto_perfil
          FROM personal_operativo 
          WHERE estado = 1 
          ORDER BY apellido_paterno ASC
        `),db.query(`
          SELECT 
            id_entidad AS value, 
            nombre_entidad AS label,
            tipo_entidad
          FROM entidades 
          WHERE estado = 1 
          ORDER BY nombre_entidad ASC
        `),
      ];

      if (idsTipoLugar.length > 0) {
        queries.push(
          db.query(
            `SELECT l.id_lugar AS value, l.nombre_lugar AS label
             FROM lugar l
             WHERE l.id_tipo_lugar IN (?)
             ORDER BY l.nombre_lugar ASC`,
            [idsTipoLugar]
          )
        );
      }

      const results = await Promise.all(queries);

      const resp = {
        modalidades: results[0][0],
        usuarios: results[1][0],
        origenes: results[2][0],
        camaras: results[3][0],
        tipos_patrullaje: results[4][0],
        modalidades_patrullaje: results[5][0],
        tipos_via: results[6][0],
        personal_operativo: results[7][0],
        entidades: results[8][0],
      };

      if (idsTipoLugar.length > 0) {
    resp.lugares = results[9][0];
      }

      return resp;
    });

    res.json(data);
  } catch (error) {
    console.error("Error catálogos unificados:", error);
    res.status(500).json({ error: "Error interno al cargar catálogos" });
  }
});

app.get("/catalogos/completo/lugarcecom", async (req, res) => {
  const { idTipoP } = req.query;
  const idsTipoP = idTipoP
    ? String(idTipoP)
        .split(",")
        .map((n) => parseInt(n.trim(), 10))
        .filter((n) => !Number.isNaN(n))
    : [];

  const cacheKey = `lugarcecom_${idsTipoP.join(",") || "all"}`;

  try {
    const data = await obtenerConCache(cacheKey, async () => {
      const queries = [
        db.query("SELECT id AS value, nombre AS label FROM cat_modalidad ORDER BY nombre"),
        db.query(`
          SELECT u.id_usuario AS value, 
            CONCAT(p.apellido_paterno, ' ', p.apellido_materno, ', ', p.nombres) AS label 
          FROM usuarios_sistema u 
          INNER JOIN persona p ON u.id_usuario = p.id_persona
          WHERE p.estado_laboral = 'ACTIVO'
          ORDER BY p.apellido_paterno, p.nombres
        `),
        db.query("SELECT id_origen AS value, descripcion AS label FROM origen ORDER BY descripcion"),
        db.query(
          'SELECT id_camara AS value, CONCAT(codigo_camara, " - ", nombre_camara) AS label FROM camara WHERE estado = 1 ORDER BY codigo_camara ASC'
        ),
        idsTipoP.length > 0
          ? db.query("SELECT id_tipop AS value, nombre AS label FROM tipo_patrullaje WHERE id_tipop IN (?)", [
              idsTipoP,
            ])
          : db.query("SELECT id_tipop AS value, nombre AS label FROM tipo_patrullaje ORDER BY nombre"),
        db.query("SELECT id_modalidadp AS value, nombre AS label FROM modalidad_patrullaje ORDER BY nombre"),
        db.query("SELECT id_tipo_via AS value, abreviatura AS label FROM tipo_via ORDER BY abreviatura ASC"),
        db.query(`
          SELECT 
            id_persona AS value, 
            CONCAT(apellido_paterno, ' ', apellido_materno, ', ', nombres) AS label,
            documento_numero,
            cargo_operativo,
            foto_perfil
          FROM personal_operativo 
          WHERE estado = 1 
          ORDER BY apellido_paterno ASC
        `),
        db.query(
          `SELECT l.id_lugar AS value, l.nombre_lugar AS label 
           FROM lugar l
           WHERE l.id_lugar IN (?) OR l.id_lugar BETWEEN 2042 AND 2050
           ORDER BY l.nombre_lugar ASC`,
          [[2121]]
        ),
      ];

      const results = await Promise.all(queries);
      return {
        modalidades: results[0][0],
        usuarios: results[1][0],
        origenes: results[2][0],
        camaras: results[3][0],
        tipos_patrullaje: results[4][0],
        modalidades_patrullaje: results[5][0],
        tipos_via: results[6][0],
        personal_operativo: results[7][0],
        lugares: results[8][0],
      };
    });

    res.json(data);
  } catch (error) {
    console.error("Error al cargar lugarcecom:", error);
    res.status(500).json({ error: "Error interno al cargar catálogos" });
  }
});




// En tu servidor (archivo de rutas)
app.get("/catalogos/lugares", async (req, res) => {
  const { tipo } = req.query;
  if (!tipo) {
    return res.status(400).json({ error: "Falta el parámetro tipo" });
  }

  try {
    const rows = await obtenerConCache(`cat_lugares_${tipo}`, async () => {
      const [r] = await db.query(
        "SELECT id_lugar AS value, nombre_lugar AS label FROM lugar WHERE id_tipo_lugar = ? ORDER BY nombre_lugar ASC",
        [tipo]
      );
      return r;
    });
    res.json(rows);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});
let ocurrenciasCacheVersion = 1;

// 1. MODALIDADES CON CACHÉ (15 min)
app.get("/catalogos/modalidad", async (req, res) => {
  try {
    const rows = await obtenerConCache("cat_modalidades_simple", async () => {
      const [r] = await db.query(
        "SELECT id AS value, nombre AS label FROM cat_modalidad ORDER BY nombre ASC"
      );
      return r;
    });
    res.json(rows);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// 2. LISTADO 12H: DEVUELVE id_modalidad, turno, id_lugar + CACHÉ 15s
app.get("/ocurrencias/listar/tablasipcop-rango12h", async (req, res) => {
  try {
    const page = Math.max(1, parseInt(req.query.page || req.query.pagina, 10) || 1);
    const limit = Math.min(Math.max(1, parseInt(req.query.limit || req.query.limite, 10) || 50), 50);
    const offset = (page - 1) * limit;

    const fecha_inicio = req.query.fechaInicio || req.query.fecha_inicio || "";
    const fecha_fin = req.query.fechaFin || req.query.fecha_fin || "";
    const idUsuarioLogueado = req.query.id_usuario ? String(req.query.id_usuario).trim() : "";
    const filtroModalidad = req.query.filtro_modalidad ? String(req.query.filtro_modalidad).trim() : "";

    const cacheKey = `rango12h_v${ocurrenciasCacheVersion}_${fecha_inicio || "12h"}_${fecha_fin || "12h"}_u${idUsuarioLogueado || "all"}_f${filtroModalidad || "all"}_p${page}_l${limit}`;

    const respuesta = await obtenerConCache(
      cacheKey,
      async () => {
        const whereConditions = [];
        const paramsWhere = [];

        if (fecha_inicio && fecha_fin) {
          whereConditions.push("o.fecha_reporte BETWEEN ? AND ?");
          paramsWhere.push(fecha_inicio, fecha_fin);
        } else {
          whereConditions.push(
            "o.fecha_reporte >= DATE_SUB(CONVERT_TZ(UTC_TIMESTAMP(), '+00:00', '-05:00'), INTERVAL 12 HOUR)"
          );
        }

        if (idUsuarioLogueado) {
          whereConditions.push("o.id_usuario = ?");
          paramsWhere.push(idUsuarioLogueado);
        }

        if (filtroModalidad === "SOLO_139_140") {
          whereConditions.push("COALESCE(o.id_modalidad_inicial, o.id_modalidad) IN (139, 140)");
        } else if (filtroModalidad === "EXCLUIR_139_140") {
          whereConditions.push("COALESCE(o.id_modalidad_inicial, o.id_modalidad) NOT IN (139, 140)");
        }

        const whereClause = "WHERE " + whereConditions.join(" AND ");

        const countSql = `
          SELECT COUNT(o.id_ocurrencia) AS total 
          FROM ocurrencia_registro o
          ${whereClause}
        `;

        const sql = `
          SELECT 
            o.id_ocurrencia,
            DATE_FORMAT(o.fecha_reporte, '%Y-%m-%d %H:%i:%s') AS fecha_reporte,
            DATE_FORMAT(o.fecha_evento, '%Y-%m-%d') AS fecha_evento,
            o.hora_alerta,
            o.hora_llegada,
            o.hora_repliegue,
            o.distancia_metros,
            o.referencia,
            o.turno,
            o.id_lugar,
            COALESCE(o.id_modalidad_inicial, o.id_modalidad) AS id_modalidad,
            o.unidad_encargada,
            o.descripcion AS ocurrencia_descripcion,
            o.codigo_seguimiento,
            o.estado,
            o.patrimonio_real,
            o.arresto_ciudadano,
            CONCAT(p.apellido_paterno, ' ', p.apellido_materno, ', ', p.nombres) AS persona_nombre_completo,
            p.documento_numero AS persona_dni,
            dlo.numero_telefono,
            dlo.nombre_informante,
            m.nombre AS modalidad_nombre,
            ori.descripcion AS origen_descripcion,
            tp.nombre AS tipo_patrullaje_nombre,
            l.nombre_lugar,
            v.nombre_via AS via_nombre,

                        (SELECT CAST(COALESCE(
                JSON_ARRAYAGG(JSON_OBJECT(
                    'id_detalle_victima', dv_sub.id_detalle_victima,
                    'nombre_victima', dv_sub.nombre_victima,
                    'edad', dv_sub.edad,
                    'placa_victima', dv_sub.placa_victima,
                    'id_relacion_v', dv_sub.id_relacion_v
                )),
                '[]'
            ) AS CHAR)
             FROM detalle_victimas_ocurrencia dv_sub
             WHERE dv_sub.id_ocurrencia = o.id_ocurrencia
            ) AS victimas_json,

            (SELECT CAST(COALESCE(
                JSON_ARRAYAGG(JSON_OBJECT(
                    'id_detalle_agresor', da_sub.id_detalle_agresor,
                    'nombre_agresor', da_sub.nombre_agresor,
                    'edad', da_sub.edad,
                    'placa_agresor', da_sub.placa_agresor
                )),
                '[]'
            ) AS CHAR)
             FROM detalle_agresores_ocurrencia da_sub
             WHERE da_sub.id_ocurrencia = o.id_ocurrencia
            ) AS agresores_json,
            (SELECT CONCAT_WS(' ', pnp_sub.grado, pnp_sub.nombres, pnp_sub.apellidos)
             FROM ocurrencia_vehiculo_detalle ovd_sub
             INNER JOIN cat_pnp pnp_sub ON ovd_sub.id_pnp = pnp_sub.id_pnp
             WHERE ovd_sub.id_ocurrencia = o.id_ocurrencia AND ovd_sub.id_pnp IS NOT NULL
             LIMIT 1
            ) AS pnp_nombre_completo,
            (SELECT COALESCE(
                JSON_ARRAYAGG(
                  IF(tvh.descripcion IS NOT NULL AND tvh.descripcion != '', 
                     CONCAT(spf.placa, ' (', tvh.descripcion, ')'), 
                     spf.placa)
                ),
                JSON_ARRAY()
              )
             FROM ocurrencia_vehiculo_detalle ovd
             LEFT JOIN sipcop_flota_municipal spf ON spf.id_unidad = ovd.id_unidad
             LEFT JOIN tipo_vehiculo tvh ON ovd.id_tipo_vehiculo = tvh.id_tipo_vehiculo
             WHERE ovd.id_ocurrencia = o.id_ocurrencia
            ) AS vehiculos_json,
(SELECT COALESCE(
                JSON_ARRAYAGG(ent.nombre_entidad),
                JSON_ARRAY()
               )
             FROM detalle_entidades_ocurrencia deo
             INNER JOIN entidades ent ON deo.id_entidad = ent.id_entidad
             WHERE deo.id_ocurrencia = o.id_ocurrencia AND ent.estado = 1
            ) AS entidades_json,


            (SELECT COALESCE(JSON_ARRAYAGG(camar.nombre_camara), JSON_ARRAY()) 
             FROM detalle_camara_ocurrencia dcam 
             INNER JOIN camara camar ON dcam.id_camara = camar.id_camara 
             WHERE dcam.id_ocurrencia = o.id_ocurrencia
            ) AS camaras_json,
            (SELECT COALESCE(JSON_ARRAYAGG(f.url_imagen), JSON_ARRAY()) 
             FROM foto_ocurrencia_registro f 
             WHERE f.id_ocurrencia = o.id_ocurrencia AND f.url_imagen IS NOT NULL
            ) AS fotos_json
          FROM ocurrencia_registro o
          LEFT JOIN usuarios_sistema us ON o.id_usuario = us.id_usuario 
          LEFT JOIN persona p ON us.id_persona = p.id_persona
          LEFT JOIN lugar l ON o.id_lugar = l.id_lugar
          LEFT JOIN via v ON l.id_via = v.id_via
          LEFT JOIN origen ori ON o.id_origen = ori.id_origen 
          LEFT JOIN cat_modalidad m ON COALESCE(o.id_modalidad_inicial, o.id_modalidad) = m.id
          LEFT JOIN tipo_patrullaje tp ON o.id_tipop = tp.id_tipop
          LEFT JOIN detalle_llamada_ocurrencia dlo ON o.id_ocurrencia = dlo.id_ocurrencia
          ${whereClause}
          ORDER BY o.fecha_reporte DESC 
          LIMIT ? OFFSET ?
        `;

        const [[countRows], [rows]] = await Promise.all([
          db.query(countSql, paramsWhere),
          db.query(sql, [...paramsWhere, limit, offset]),
        ]);

        const totalRegistros = countRows[0]?.total || 0;

        const parseArr = (val) => {
          if (!val) return [];
          if (Array.isArray(val)) return val;
          try {
            const parsed = JSON.parse(val);
            return Array.isArray(parsed) ? parsed : [];
          } catch {
            return [];
          }
        };

        const datosMapeados = rows.map((item) => {
          const listaFotos = parseArr(item.fotos_json).filter((f) => f && f !== "null" && f !== "");
          const listaCamaras = parseArr(item.camaras_json);
          const listaVehiculos = parseArr(item.vehiculos_json);
          let listaEntidades = [];
          const listaVictimas = parseArr(item.victimas_json);
const listaAgresores = parseArr(item.agresores_json);

      try {
        if (item.entidades_json) {
          listaEntidades = Array.isArray(item.entidades_json)
            ? item.entidades_json
            : JSON.parse(item.entidades_json);
        }
      } catch (e) {
        listaEntidades = [];
      }

      listaEntidades = listaEntidades.filter((e) => e && e !== "null" && String(e).trim() !== "");

          return {
            ...item,
            fecha_evento: item.fecha_evento || "S/F",
            fecha_reporte: item.fecha_reporte || "S/F",
            placa_con_tipo: listaVehiculos.length > 0 ? listaVehiculos.join(", ") : "Sin dato",
            vehiculos: listaVehiculos,
            camaras: listaCamaras,
            entidades: listaEntidades,
              victimas: listaVictimas,
  agresores: listaAgresores,

  // Compatibilidad con pantallas que usan el primer registro
  nombre_victima: listaVictimas[0]?.nombre_victima || "",
  edad_victima: listaVictimas[0]?.edad || "",
  relacion_victima: listaVictimas[0]?.id_relacion_v || null,

  nombre_agresor: listaAgresores[0]?.nombre_agresor || "",
  edad_agresor: listaAgresores[0]?.edad || "",
  placa_agresor: listaAgresores[0]?.placa_agresor || "",
            total_fotos: listaFotos.length,
            tiene_fotos: listaFotos.length > 0,
            foto_principal: listaFotos[0] || null,
            fotos: listaFotos,
            lista_fotos: listaFotos,
          };
        });

        return {
          success: true,
          total: totalRegistros,
          paginaActual: page,
          registrosPorPagina: limit,
          data: datosMapeados,
        };
      },
      15 * 1000
    );

    res.json(respuesta);
  } catch (error) {
    console.error("ERROR EN /ocurrencias/listar/tablasipcop-rango12h:", error);
    res.status(500).json({ success: false, total: 0, data: [] });
  }
});

// 3. EDITAR OCURRENCIA: GUARDA id_modalidad, id_modalidad_inicial Y turno + R2 FUERA DE TRANSACCIÓN


app.get("/catalogos/camposipcop", async (req, res) => {
  const { id } = req.query;
  try {
    const catalogos = await obtenerConCache("cat_campos_sipcop", async () => {
      const [
        [medios],
        [lugares],
        [consecuencias],
        [resultados],
        [relaciones],
      ] = await Promise.all([
        db.query("SELECT id_medio AS value, descripcion AS label FROM sipcop_medio"),
        db.query("SELECT id_lugarsip AS value, descripcion AS label FROM sipcop_lugar"),
        db.query("SELECT id_consecuencia AS value, descripcion AS label FROM sipcop_consecuencia"),
        db.query("SELECT id_resultado AS value, descripcion AS label FROM sipcop_resultado"),
        db.query("SELECT id_relacion_v AS value, descripcion AS label FROM sipcop_relacion_v"),
      ]);
      return { medios, lugares, consecuencias, resultados, relaciones };
    });

    let registro = {};
    if (id) {
      const [ocurrenciaRows] = await db.query(
        "SELECT * FROM ocurrencia_registro WHERE id_ocurrencia = ?",
        [id]
      );
      registro = ocurrenciaRows[0] || {};
    }

    res.json({ ...catalogos, registro });
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});
app.get("/ocurrencias/listar/tabla", async (req, res) => {
  let connection;
  try {
    connection = await db.getConnection();

    // Consulta SQL limpia sin LIMIT para paginación del lado del cliente
    const sql = `
        SELECT 
            o.id_ocurrencia,
            o.fecha_reporte,
            o.distancia_metros,
            
            -- Muestra la placa y su descripción de vehículo entre paréntesis
            IF(tvh.descripcion IS NOT NULL AND tvh.descripcion != '', 
               CONCAT(spf.placa, ' (', tvh.descripcion, ')'), 
               spf.placa
            ) AS placa_con_tipo,
            
            ovd.tipo_asignacion,
            o.codigo_seguimiento,
            ori.descripcion AS origen_descripcion,
            o.fecha_evento,
            o.hora_alerta,
            o.hora_llegada,
            o.hora_repliegue,
            o.descripcion AS ocurrencia_descripcion,
            l.nombre_lugar,
            o.unidad_encargada,
            o.referencia,
            
            -- Información de la Persona (Usuario que registra)
            p.documento_numero AS persona_dni,
            CONCAT(p.apellido_paterno, ' ', p.apellido_materno, ', ', p.nombres) AS persona_nombre_completo,

            -- Nombres de catálogos
            m.nombre AS modalidad_nombre,
            v.nombre_via AS via_nombre,
            c.numero_cuadra AS cuadra,
            tp.nombre AS tipo_patrullaje_nombre,
            mp.nombre AS mod_patrullaje_nombre,

            -- Ubicación formateada
            l.id_lugar AS value, 
            CONCAT(COALESCE(tv.abreviatura, ''), ' ', COALESCE(v.nombre_via, ''), ' CDRA. ', COALESCE(c.numero_cuadra, '')) AS label,
            
            -- Subconsultas para fotos
            (SELECT COUNT(*) FROM foto_ocurrencia_registro f 
             WHERE f.id_ocurrencia = o.id_ocurrencia) AS total_fotos,
            
            (SELECT url_imagen FROM foto_ocurrencia_registro f 
             WHERE f.id_ocurrencia = o.id_ocurrencia LIMIT 1) AS foto_principal

        FROM ocurrencia_registro o
        -- Relación con Persona / Usuario
        LEFT JOIN usuarios_sistema us ON o.id_usuario = us.id_usuario 
        LEFT JOIN persona p ON us.id_persona = p.id_persona

        -- Catálogos de ubicación
        LEFT JOIN lugar l ON o.id_lugar = l.id_lugar
        LEFT JOIN via v ON l.id_via = v.id_via
        LEFT JOIN cuadra c ON l.id_cuadra = c.id_cuadra
        LEFT JOIN tipo_via tv ON v.id_tipo_via = tv.id_tipo_via

        -- Origen e Infraestructura
        INNER JOIN origen ori ON o.id_origen = ori.id_origen 
        LEFT JOIN cat_modalidad m ON o.id_modalidad = m.id

        -- RELACIÓN CON VEHÍCULOS, FLOTA MUNICIPAL Y TIPOS DE VEHÍCULO
        LEFT JOIN ocurrencia_vehiculo_detalle ovd ON ovd.id_ocurrencia = o.id_ocurrencia
        LEFT JOIN sipcop_flota_municipal spf ON spf.id_unidad = ovd.id_unidad
        LEFT JOIN tipo_vehiculo tvh ON ovd.id_tipo_vehiculo = tvh.id_tipo_vehiculo

        -- Tipos de patrullaje
        LEFT JOIN tipo_patrullaje tp ON o.id_tipop = tp.id_tipop
        LEFT JOIN modalidad_patrullaje mp ON o.id_modalidadp = mp.id_modalidadp

       ORDER BY o.fecha_reporte DESC LIMIT 1000
        `;

    const [rows] = await connection.query(sql);

    // Formateo mapeado para tu componente TSX de Frontend
    const respuesta = rows.map((item) => ({
      ...item,
      fecha_evento: item.fecha_evento
        ? new Date(item.fecha_evento).toISOString().split("T")[0]
        : "S/F",
      tiene_fotos: item.total_fotos > 0,
      fotos: item.foto_principal ? [item.foto_principal] : [],
    }));

    res.json(respuesta);
  } catch (error) {
    console.error("ERROR EN /ocurrencias/listar/modvehi:", error);
    res.status(500).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});
const XLSX = require('xlsx');

app.get("/ocurrencias/exportar-excel-totalseg", async (req, res) => {
  let connection;
  const { fecha_inicio, fecha_fin } = req.query;

  if (!fecha_inicio || !fecha_fin) {
    return res.status(400).json({ success: false, message: "Faltan las fechas de inicio y fin" });
  }

  try {
    connection = await db.getConnection();
    console.log(`Iniciando exportación Excel para el rango: ${fecha_inicio} hasta ${fecha_fin}`);

    // Consulta con los mismos campos formateados para que el Excel salga completo e idéntico a tu vista
    const sql = `
        SELECT 
            o.id_ocurrencia,
            o.fecha_reporte,
            o.distancia_metros,
            
            IF(tvh.descripcion IS NOT NULL AND tvh.descripcion != '', 
               CONCAT(spf.placa, ' (', tvh.descripcion, ')'), 
               spf.placa
            ) AS placa_con_tipo,
            
            ovd.tipo_asignacion,
            o.codigo_seguimiento,
            ori.descripcion AS origen_descripcion,
            o.fecha_evento,
            o.hora_alerta,
            o.hora_llegada,
            o.hora_repliegue,
            o.descripcion AS ocurrencia_descripcion,
            l.nombre_lugar,
            o.unidad_encargada,
            o.referencia,
            
            p.documento_numero AS persona_dni,
            CONCAT(p.apellido_paterno, ' ', p.apellido_materno, ', ', p.nombres) AS persona_nombre_completo,

            m.nombre AS modalidad_nombre,
            v.nombre_via AS via_nombre,
            c.numero_cuadra AS cuadra,
            tp.nombre AS tipo_patrullaje_nombre,
            mp.nombre AS mod_patrullaje_nombre,

            CONCAT(COALESCE(tv.abreviatura, ''), ' ', COALESCE(v.nombre_via, ''), ' CDRA. ', COALESCE(c.numero_cuadra, '')) AS label

        FROM ocurrencia_registro o
        LEFT JOIN usuarios_sistema us ON o.id_usuario = us.id_usuario 
        LEFT JOIN persona p ON us.id_persona = p.id_persona
        LEFT JOIN lugar l ON o.id_lugar = l.id_lugar
        LEFT JOIN via v ON l.id_via = v.id_via
        LEFT JOIN cuadra c ON l.id_cuadra = c.id_cuadra
        LEFT JOIN tipo_via tv ON v.id_tipo_via = tv.id_tipo_via
        INNER JOIN origen ori ON o.id_origen = ori.id_origen 
        LEFT JOIN cat_modalidad m ON o.id_modalidad = m.id
        LEFT JOIN ocurrencia_vehiculo_detalle ovd ON ovd.id_ocurrencia = o.id_ocurrencia
        LEFT JOIN sipcop_flota_municipal spf ON spf.id_unidad = ovd.id_unidad
        LEFT JOIN tipo_vehiculo tvh ON ovd.id_tipo_vehiculo = tvh.id_tipo_vehiculo
        LEFT JOIN tipo_patrullaje tp ON o.id_tipop = tp.id_tipop
        LEFT JOIN modalidad_patrullaje mp ON o.id_modalidadp = mp.id_modalidadp

        WHERE o.fecha_reporte BETWEEN ? AND ?
        ORDER BY o.fecha_reporte DESC
    `;

    // Pasamos las fechas como parámetros seguros para evitar inyecciones SQL
    const [rows] = await connection.query(sql, [fecha_inicio, fecha_fin]);

    if (!rows || rows.length === 0) {
      return res.status(404).json({ success: false, message: "No hay registros en este rango de fechas" });
    }

    // Crear la hoja de Excel en memoria usando xlsx
    const ws = XLSX.utils.json_to_sheet(rows);
    const wb = XLSX.utils.book_new();
    XLSX.utils.book_append_sheet(wb, ws, "Historial_Operativo");
    
    // Generar el archivo binario
    const buffer = XLSX.write(wb, { type: 'buffer', bookType: 'xlsx' });
    
    // Enviar el archivo como respuesta de descarga directa al navegador
    res.setHeader('Content-Disposition', 'attachment; filename="Reporte_SIPCOP_General.xlsx"');
    res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    res.send(buffer);

  } catch (error) {
    console.error("ERROR EN /ocurrencias/exportar-excel:", error);
    res.status(500).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});
app.get("/ocurrencias/exportar-excel-total", async (req, res) => {
  let connection;
  const { fecha_inicio, fecha_fin } = req.query;

  if (!fecha_inicio || !fecha_fin) {
    return res.status(400).json({ success: false, message: "Faltan las fechas de inicio y fin" });
  }

  try {
    connection = await db.getConnection();
    console.log(`Iniciando exportación Excel optimizada en servidor para el rango: ${fecha_inicio} hasta ${fecha_fin}`);

    const sql = `
        WITH pnp_agg AS (
            SELECT 
                id_ocurrencia,
                GROUP_CONCAT(CONCAT('(', pos, ') ', CONCAT(IFNULL(apellidos, ''), ', ', IFNULL(nombres, ''), ' (DNI: ', IFNULL(dni, '-'), ', Grado: ', IFNULL(grado, '-'), ')')) ORDER BY pos SEPARATOR '\n') AS pnp_datos
            FROM (
                SELECT ovd.id_ocurrencia, ovd.id_detalle, cp.apellidos, cp.nombres, cp.dni, cp.grado,
                       ROW_NUMBER() OVER (PARTITION BY ovd.id_ocurrencia ORDER BY ovd.id_detalle) AS pos
                FROM ocurrencia_vehiculo_detalle ovd
                INNER JOIN cat_pnp cp ON ovd.id_pnp = cp.id_pnp
            ) sub_pnp
            GROUP BY id_ocurrencia
        ),
        vic_grouped AS (
            SELECT 
                id_ocurrencia,
                GROUP_CONCAT(CONCAT('(', pos, ') ', IFNULL(nombre_victima, 'NO IDENTIFICADO')) ORDER BY pos SEPARATOR '\n') AS victimas_nombres,
                GROUP_CONCAT(CONCAT('(', pos, ') ', IFNULL(CAST(edad AS CHAR), '')) ORDER BY pos SEPARATOR '\n') AS victimas_edades,
                GROUP_CONCAT(CONCAT('(', pos, ') ', IFNULL(placa_victima, '')) ORDER BY pos SEPARATOR '\n') AS victimas_placas,
                GROUP_CONCAT(CONCAT('(', pos, ') ', IFNULL(rv.descripcion, 'SIN RELACIÓN')) ORDER BY pos SEPARATOR '\n') AS victimas_relacion
            FROM (
                SELECT id_ocurrencia, id_detalle_victima, nombre_victima, edad, placa_victima, id_relacion_v,
                       ROW_NUMBER() OVER (PARTITION BY id_ocurrencia ORDER BY id_detalle_victima) AS pos
                FROM detalle_victimas_ocurrencia
            ) dv
            LEFT JOIN sipcop_relacion_v rv ON dv.id_relacion_v = rv.id_relacion_v
            GROUP BY id_ocurrencia
        ),
        agr_grouped AS (
            SELECT 
                id_ocurrencia,
                GROUP_CONCAT(CONCAT('(', pos, ') ', IFNULL(nombre_agresor, 'NO IDENTIFICADO')) ORDER BY pos SEPARATOR '\n') AS agresores_nombres,
                GROUP_CONCAT(CONCAT('(', pos, ') ', IFNULL(CAST(edad AS CHAR), '')) ORDER BY pos SEPARATOR '\n') AS agresores_edades,
                GROUP_CONCAT(CONCAT('(', pos, ') ', IFNULL(placa_agresor, '')) ORDER BY pos SEPARATOR '\n') AS agresores_placas
            FROM (
                SELECT id_ocurrencia, id_detalle_agresor, nombre_agresor, edad, placa_agresor,
                       ROW_NUMBER() OVER (PARTITION BY id_ocurrencia ORDER BY id_detalle_agresor) AS pos
                FROM detalle_agresores_ocurrencia
            ) agr
            GROUP BY id_ocurrencia
        ),
        foto_agg AS (
            SELECT 
                id_ocurrencia,
                MAX(CASE WHEN nro = 1 THEN url_imagen END) AS foto_1,
                MAX(CASE WHEN nro = 2 THEN url_imagen END) AS foto_2,
                MAX(CASE WHEN nro = 3 THEN url_imagen END) AS foto_3,
                MAX(CASE WHEN nro = 4 THEN url_imagen END) AS foto_4
            FROM (
                SELECT id_ocurrencia, url_imagen, id_foto,
                       ROW_NUMBER() OVER (PARTITION BY id_ocurrencia ORDER BY id_foto) AS nro
                FROM foto_ocurrencia_registro
            ) f_base 
            GROUP BY id_ocurrencia
        )
        SELECT 
            o.id_ocurrencia AS ID,
          DATE_FORMAT(o.fecha_reporte, '%d/%m/%Y %H:%i:%s') AS MARCA_TEMPORAL,
            p.documento_numero AS DNI_SERENO,
            CONCAT(p.apellido_paterno, ' ', p.apellido_materno, ', ', p.nombres) AS APELLIDOS_NOMBRES,
            ori.descripcion AS ORIGEN,
            tp.nombre AS TIPO_PATRULLAJE,
            mp.nombre AS MODALIDAD_PATRULLAJE,
            tvh.descripcion AS TIPO_UNIDAD,
            spf.placa AS PLACA,
            o.turnr AS TURNO,
          TIME_FORMAT(o.hora_alerta, '%H:%i') AS HORA_ALERTA,
            TIME_FORMAT(o.hora_llegada, '%H:%i') AS HORA_LLEGADA,
            TIME_FORMAT(o.hora_repliegue, '%H:%i') AS HORA_REPLIEGUE,
           DATE_FORMAT(o.fecha_evento, '%d/%m/%Y') AS FECHA_OCURRENCIA,
            o.referencia AS REFERENCIA,
            l.nombre_lugar AS DIRECCIÓN_CONSOLIDADA,
            CONCAT(o.latitud_gps, ' ', o.longitud_gps) AS COORDENADA,
            o.descripcion AS DATOS_IMPORTANTES,
            foto_agg.foto_1 AS ADJUNTO_1,
            foto_agg.foto_2 AS ADJUNTO_2,
            foto_agg.foto_3 AS ADJUNTO_3,
            foto_agg.foto_4 AS ADJUNTO_4,
            cgen.nombre AS GENERICO,
            cesp.nombre AS ESPECIFICO,
            m.nombre AS MODALIDAD,
            pnp_agg.pnp_datos AS DATOS_EFECTIVO,
            SR.descripcion AS RESULTADO,
            SC.descripcion AS CONSECUENCIA,
            SL.descripcion AS LUGAR,
            SM.descripcion AS MEDIO,
            o.estado_involucrados AS IDENTIDAD,
            v_grp.victimas_nombres AS VICTIMA_NOMBRE,
            v_grp.victimas_edades AS VICTIMA_EDAD,
            v_grp.victimas_placas AS VICTIMA_PLACA,
            v_grp.victimas_relacion AS RELACION_CON_AGRESOR,
            a_grp.agresores_nombres AS AGRESOR_NOMBRE,
            a_grp.agresores_edades AS AGRESOR_EDAD,
            a_grp.agresores_placas AS AGRESOR_PLACA,
 
         IF(o.codigo_seguimiento IS NOT NULL AND TRIM(o.codigo_seguimiento) != '', 
               CONCAT(o.codigo_seguimiento, '-MDJM-GSC-SGS'), 
               ''
            ) AS NUMERO_DOCUMENTO,
             o.estado AS ESTADO

        FROM ocurrencia_registro o
        INNER JOIN origen ori ON o.id_origen = ori.id_origen 
        LEFT JOIN usuarios_sistema us ON o.id_usuario = us.id_usuario 
        LEFT JOIN persona p ON us.id_persona = p.id_persona
        LEFT JOIN lugar l ON o.id_lugar = l.id_lugar
        LEFT JOIN via v ON l.id_via = v.id_via
        LEFT JOIN cuadra c ON l.id_cuadra = c.id_cuadra
        LEFT JOIN tipo_via tv ON v.id_tipo_via = tv.id_tipo_via
        LEFT JOIN cat_modalidad m ON o.id_modalidad = m.id
        LEFT JOIN cat_especifica cesp ON m.especifica_id = cesp.id
        LEFT JOIN cat_generica cgen ON cesp.generica_id = cgen.id
        LEFT JOIN tipo_patrullaje tp ON o.id_tipop = tp.id_tipop
        LEFT JOIN modalidad_patrullaje mp ON o.id_modalidadp = mp.id_modalidadp
        LEFT JOIN sipcop_resultado SR ON SR.id_resultado = o.id_resultado_real
        LEFT JOIN sipcop_medio SM ON SM.id_medio = o.id_medio_real
        LEFT JOIN sipcop_lugar SL ON SL.id_lugarsip = o.id_lugar_real
        LEFT JOIN sipcop_consecuencia SC ON SC.id_consecuencia = o.id_consecuencia_real

        LEFT JOIN ocurrencia_vehiculo_detalle ovd ON ovd.id_ocurrencia = o.id_ocurrencia
        LEFT JOIN sipcop_flota_municipal spf ON spf.id_unidad = ovd.id_unidad
        LEFT JOIN tipo_vehiculo tvh ON ovd.id_tipo_vehiculo = tvh.id_tipo_vehiculo

        LEFT JOIN pnp_agg ON pnp_agg.id_ocurrencia = o.id_ocurrencia
        LEFT JOIN vic_grouped v_grp ON v_grp.id_ocurrencia = o.id_ocurrencia
        LEFT JOIN agr_grouped a_grp ON a_grp.id_ocurrencia = o.id_ocurrencia
        LEFT JOIN foto_agg ON foto_agg.id_ocurrencia = o.id_ocurrencia

        WHERE o.fecha_reporte BETWEEN ? AND ?
        ORDER BY o.fecha_reporte DESC
        LIMIT 10000
    `;

    const [rows] = await connection.query(sql, [fecha_inicio, fecha_fin]);

    if (!rows || rows.length === 0) {
      return res.status(404).json({ success: false, message: "No hay registros en este rango de fechas" });
    }

    // Crear la hoja de Excel directamente en Node.js
    const ws = XLSX.utils.json_to_sheet(rows);
    const wb = XLSX.utils.book_new();
    XLSX.utils.book_append_sheet(wb, ws, "Historial_Operativo");
    
    const buffer = XLSX.write(wb, { type: 'buffer', bookType: 'xlsx' });
    
    res.setHeader('Content-Disposition', 'attachment; filename="Reporte_SIPCOP_General.xlsx"');
    res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    res.send(buffer);

  } catch (error) {
    console.error("ERROR EN /ocurrencias/exportar-excel-total:", error);
    res.status(500).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});
// Función helper para parsear JSON de forma segura y limpia
const safeJSONParse = (jsonString, fallback = []) => {
  if (!jsonString) return fallback;
  try {
    return typeof jsonString === "string" ? JSON.parse(jsonString) : jsonString;
  } catch (e) {
    return fallback;
  }
};



app.get("/ocurrencias/listar/tablasipcop-rango", async (req, res) => {
  try {
    const page = Math.max(1, parseInt(req.query.page || req.query.pagina, 10) || 1);
    const limit = Math.min(Math.max(1, parseInt(req.query.limit || req.query.limite, 10) || 50), 50);
    const offset = (page - 1) * limit;

    const fecha_inicio = req.query.fechaInicio || req.query.fecha_inicio || "";
    const fecha_fin = req.query.fechaFin || req.query.fecha_fin || "";

    const cacheKey = `rango_v${ocurrenciasCacheVersion}_${fecha_inicio || "12h"}_${fecha_fin || "12h"}_p${page}_l${limit}`;

    const respuesta = await obtenerConCache(
      cacheKey,
      async () => {
        let whereClause = "";
        const paramsWhere = [];

        if (fecha_inicio && fecha_fin) {
          whereClause = "WHERE o.fecha_reporte BETWEEN ? AND ?";
          paramsWhere.push(fecha_inicio, fecha_fin);
        } else {
          whereClause =
            "WHERE o.fecha_reporte >= DATE_SUB(CONVERT_TZ(UTC_TIMESTAMP(), '+00:00', '-05:00'), INTERVAL 12 HOUR)";
        }

        const countSql = `
          SELECT COUNT(o.id_ocurrencia) AS total 
          FROM ocurrencia_registro o
          ${whereClause}
        `;

        const sql = `
          SELECT 
            o.id_ocurrencia,o.turno,o.turnr, o.turnrm,
            DATE_FORMAT(o.fecha_reporte, '%Y-%m-%d %H:%i:%s') AS fecha_reporte,
            DATE_FORMAT(o.fecha_evento, '%Y-%m-%d') AS fecha_evento,
            o.hora_alerta,
            o.hora_llegada,
            o.hora_repliegue,
             -- COMPARACIÓN DIRECTAMENTE EN SQL: Compara 'turno' con 'turnr' y 'turnrm'
            CASE 
                WHEN o.turno = o.turnr OR o.turno = o.turnrm THEN 'Sí'
                ELSE 'No'
            END AS turno_coincide,
            o.distancia_metros,
            o.referencia,
            o.unidad_encargada,
            o.descripcion AS ocurrencia_descripcion,
            o.codigo_seguimiento,
            o.estado,
            o.patrimonio_real,
            o.arresto_ciudadano,
            o.id_lugar,
            CONCAT(p.apellido_paterno, ' ', p.apellido_materno, ', ', p.nombres) AS persona_nombre_completo,
            p.documento_numero AS persona_dni,
            dlo.numero_telefono,
            dlo.nombre_informante,
            m.nombre AS modalidad_nombre,
            ori.descripcion AS origen_descripcion,
            tp.nombre AS tipo_patrullaje_nombre,
            l.nombre_lugar,
            v.nombre_via AS via_nombre,
            (SELECT COALESCE(
                JSON_ARRAYAGG(
                  IF(tvh.descripcion IS NOT NULL AND tvh.descripcion != '', 
                     CONCAT(spf.placa, ' (', tvh.descripcion, ')'), 
                     spf.placa)
                ),
                JSON_ARRAY()
              )
             FROM ocurrencia_vehiculo_detalle ovd
             LEFT JOIN sipcop_flota_municipal spf ON spf.id_unidad = ovd.id_unidad
             LEFT JOIN tipo_vehiculo tvh ON ovd.id_tipo_vehiculo = tvh.id_tipo_vehiculo
             WHERE ovd.id_ocurrencia = o.id_ocurrencia
            ) AS vehiculos_json,
            (SELECT COALESCE(JSON_ARRAYAGG(camar.nombre_camara), JSON_ARRAY()) 
             FROM detalle_camara_ocurrencia dcam 
             INNER JOIN camara camar ON dcam.id_camara = camar.id_camara 
             WHERE dcam.id_ocurrencia = o.id_ocurrencia
            ) AS camaras_json,
            (SELECT COALESCE(JSON_ARRAYAGG(f.url_imagen), JSON_ARRAY()) 
             FROM foto_ocurrencia_registro f 
             WHERE f.id_ocurrencia = o.id_ocurrencia AND f.url_imagen IS NOT NULL
            ) AS fotos_json
          FROM ocurrencia_registro o
          LEFT JOIN usuarios_sistema us ON o.id_usuario = us.id_usuario 
          LEFT JOIN persona p ON us.id_persona = p.id_persona
          LEFT JOIN lugar l ON o.id_lugar = l.id_lugar
          LEFT JOIN via v ON l.id_via = v.id_via
          LEFT JOIN origen ori ON o.id_origen = ori.id_origen 
          LEFT JOIN cat_modalidad m ON o.id_modalidad = m.id
          LEFT JOIN tipo_patrullaje tp ON o.id_tipop = tp.id_tipop
          LEFT JOIN detalle_llamada_ocurrencia dlo ON o.id_ocurrencia = dlo.id_ocurrencia
          ${whereClause}
          ORDER BY o.fecha_reporte DESC 
          LIMIT ? OFFSET ?
        `;

        const [[countRows], [rows]] = await Promise.all([
          db.query(countSql, paramsWhere),
          db.query(sql, [...paramsWhere, limit, offset]),
        ]);

        const totalRegistros = countRows[0]?.total || 0;

        const parseArr = (val) => {
          if (!val) return [];
          if (Array.isArray(val)) return val;
          try {
            const p = JSON.parse(val);
            return Array.isArray(p) ? p : [];
          } catch {
            return [];
          }
        };

        const datosMapeados = rows.map((item) => {
          const listaFotos = parseArr(item.fotos_json).filter((f) => f && f !== "null");
          const listaCamaras = parseArr(item.camaras_json);
          const listaVehiculos = parseArr(item.vehiculos_json);

          return {
            ...item,
            fecha_evento: item.fecha_evento || "S/F",
            fecha_reporte: item.fecha_reporte || "S/F",
            placa_con_tipo: listaVehiculos.length > 0 ? listaVehiculos.join(", ") : "Sin unidad",
            vehiculos: listaVehiculos,
            camaras: listaCamaras,
            total_fotos: listaFotos.length,
            tiene_fotos: listaFotos.length > 0,
            foto_principal: listaFotos[0] || null,
            fotos: listaFotos,
            lista_fotos: listaFotos,
          };
        });

        return {
          success: true,
          total: totalRegistros,
          paginaActual: page,
          registrosPorPagina: limit,
          data: datosMapeados,
        };
      },
      20 * 1000
    );

    res.json(respuesta);
  } catch (error) {
    console.error("ERROR EN /ocurrencias/listar/tablasipcop-rango:", error);
    res.status(500).json({ success: false, total: 0, data: [] });
  }
});







app.get("/ocurrencias/listar/exportarformato", async (req, res) => {
  let connection;
  try {
    connection = await db.getConnection();

    const sql = `
        WITH pnp_base AS (
            SELECT ovd.id_ocurrencia, ovd.id_detalle, cp.apellidos, cp.nombres, cp.dni, cp.grado
            FROM ocurrencia_vehiculo_detalle ovd
            INNER JOIN cat_pnp cp ON ovd.id_pnp = cp.id_pnp
        ),
        pnp_numbered AS (
            SELECT 
                id_ocurrencia,
                ROW_NUMBER() OVER (PARTITION BY id_ocurrencia ORDER BY id_detalle) AS pos,
                CONCAT('(', ROW_NUMBER() OVER (PARTITION BY id_ocurrencia ORDER BY id_detalle), ') ', CONCAT(IFNULL(apellidos, ''), ', ', IFNULL(nombres, ''), ' (DNI: ', IFNULL(dni, '-'), ', Grado: ', IFNULL(grado, '-'), ')')) AS texto_pnp
            FROM pnp_base
        ),
        pnp_agg AS (
            SELECT 
                id_ocurrencia,
                GROUP_CONCAT(texto_pnp ORDER BY pos SEPARATOR '\n') AS pnp_datos
            FROM pnp_numbered
            GROUP BY id_ocurrencia
        ),
        vic_base AS (
            SELECT dv.id_ocurrencia, dv.id_detalle_victima, dv.nombre_victima, dv.edad, dv.placa_victima, rv.descripcion AS rel_desc
            FROM detalle_victimas_ocurrencia dv
            LEFT JOIN sipcop_relacion_v rv ON dv.id_relacion_v = rv.id_relacion_v
        ),
        vic_numbered AS (
            SELECT 
                id_ocurrencia,
                ROW_NUMBER() OVER (PARTITION BY id_ocurrencia ORDER BY id_detalle_victima) AS pos,
                nombre_victima, edad, placa_victima, rel_desc
            FROM vic_base
        ),
        vic_grouped AS (
            SELECT 
                id_ocurrencia,
                GROUP_CONCAT(CONCAT('(', pos, ') ', IFNULL(nombre_victima, 'NO IDENTIFICADO')) ORDER BY pos SEPARATOR '\n') AS victimas_nombres,
                GROUP_CONCAT(CONCAT('(', pos, ') ', IFNULL(CAST(edad AS CHAR), '')) ORDER BY pos SEPARATOR '\n') AS victimas_edades,
                GROUP_CONCAT(CONCAT('(', pos, ') ', IFNULL(placa_victima, '')) ORDER BY pos SEPARATOR '\n') AS victimas_placas,
                GROUP_CONCAT(CONCAT('(', pos, ') ', IFNULL(rel_desc, 'SIN RELACIÓN')) ORDER BY pos SEPARATOR '\n') AS victimas_relacion
            FROM vic_numbered
            GROUP BY id_ocurrencia
        ),
        agr_base AS (
            SELECT id_ocurrencia, id_detalle_agresor, nombre_agresor, edad, placa_agresor
            FROM detalle_agresores_ocurrencia
        ),
        agr_numbered AS (
            SELECT 
                id_ocurrencia,
                ROW_NUMBER() OVER (PARTITION BY id_ocurrencia ORDER BY id_detalle_agresor) AS pos,
                nombre_agresor, edad, placa_agresor
            FROM agr_base
        ),
        agr_grouped AS (
            SELECT 
                id_ocurrencia,
                GROUP_CONCAT(CONCAT('(', pos, ') ', IFNULL(nombre_agresor, 'NO IDENTIFICADO')) ORDER BY pos SEPARATOR '\n') AS agresores_nombres,
                GROUP_CONCAT(CONCAT('(', pos, ') ', IFNULL(CAST(edad AS CHAR), '')) ORDER BY pos SEPARATOR '\n') AS agresores_edades,
                GROUP_CONCAT(CONCAT('(', pos, ') ', IFNULL(placa_agresor, '')) ORDER BY pos SEPARATOR '\n') AS agresores_placas
            FROM agr_numbered
            GROUP BY id_ocurrencia
        ),
        foto_base AS (
            SELECT id_ocurrencia, url_imagen, ROW_NUMBER() OVER (PARTITION BY id_ocurrencia ORDER BY id_foto) AS nro
            FROM foto_ocurrencia_registro
        ),
        foto_agg AS (
            SELECT 
                id_ocurrencia,
                COUNT(*) AS total_fotos,
                MAX(CASE WHEN nro = 1 THEN url_imagen END) AS foto_principal,
                MAX(CASE WHEN nro = 1 THEN url_imagen END) AS foto_1,
                MAX(CASE WHEN nro = 2 THEN url_imagen END) AS foto_2,
                MAX(CASE WHEN nro = 3 THEN url_imagen END) AS foto_3,
                MAX(CASE WHEN nro = 4 THEN url_imagen END) AS foto_4
            FROM foto_base 
            GROUP BY id_ocurrencia
        )
        SELECT 
            o.id_ocurrencia,
            o.fecha_reporte,
            o.estado_involucrados,
            o.tipo_servicio_global,
            o.turnr,
            ANY_VALUE(tvh.descripcion) AS vehiculo_tipo,
            ANY_VALUE(spf.placa) AS vehiculo_placa,
            o.estado,
            ANY_VALUE(cgen.nombre) AS cat_generica_nombre,
            ANY_VALUE(cesp.nombre) AS cat_especifica_nombre,
            CONCAT(o.latitud_gps, ' ', o.longitud_gps) AS coordenada,
            o.patrimonio_real,
            o.arresto_ciudadano,
            o.distancia_metros,
            ANY_VALUE(CONCAT_WS(' ', pnp.grado, pnp.nombres, pnp.apellidos)) AS pnp_nombre_completo,
            ANY_VALUE(IF(tvh.descripcion IS NOT NULL AND tvh.descripcion != '', 
                CONCAT(spf.placa, ' (', tvh.descripcion, ')'), 
                spf.placa
            )) AS placa_con_tipo,
            ANY_VALUE(ovd.tipo_asignacion) AS tipo_asignacion,
            o.codigo_seguimiento,
            ANY_VALUE(ori.descripcion) AS origen_descripcion,
            o.fecha_evento,
            o.hora_alerta,
            o.hora_llegada,
            o.hora_repliegue,
            o.descripcion AS ocurrencia_descripcion,
            ANY_VALUE(l.nombre_lugar) AS nombre_lugar,
            o.unidad_encargada,
            o.referencia,
            ANY_VALUE(m.codigo) AS codmod, 
            ANY_VALUE(p.documento_numero) AS persona_dni,
            ANY_VALUE(CONCAT(p.apellido_paterno, ' ', p.apellido_materno, ', ', p.nombres)) AS persona_nombre_completo,
            ANY_VALUE(m.nombre) AS modalidad_nombre,
            ANY_VALUE(v.nombre_via) AS via_nombre,
            ANY_VALUE(c.numero_cuadra) AS cuadra,
            ANY_VALUE(tp.nombre) AS tipo_patrullaje_nombre,
            ANY_VALUE(mp.nombre) AS mod_patrullaje_nombre,
            ANY_VALUE(l.id_lugar) AS value, 
            ANY_VALUE(CONCAT(COALESCE(tv.abreviatura, ''), ' ', COALESCE(v.nombre_via, ''), ' CDRA. ', COALESCE(c.numero_cuadra, ''))) AS label,
            
            ANY_VALUE(dlo.numero_telefono) AS numero_telefono,
            ANY_VALUE(dlo.nombre_informante) AS nombre_informante,
            
            ANY_VALUE(SR.descripcion) AS resultado_des,
            ANY_VALUE(SM.descripcion) AS medio_des,
            ANY_VALUE(SL.descripcion) AS lugar_des,
            ANY_VALUE(SC.descripcion) AS consecuencia_des,

            pnp_agg.pnp_datos,

            v_grp.victimas_nombres,
            v_grp.victimas_edades,
            v_grp.victimas_placas,
            v_grp.victimas_relacion,

            a_grp.agresores_nombres,
            a_grp.agresores_edades,
            a_grp.agresores_placas,

            foto_agg.foto_1,
            foto_agg.foto_2,
            foto_agg.foto_3,
            foto_agg.foto_4,
            foto_agg.total_fotos,
            foto_agg.foto_principal,

            (
              SELECT CAST(
                COALESCE(
                  JSON_ARRAYAGG(
                    JSON_OBJECT(
                      'id_detalle_victima', dv_sub.id_detalle_victima,
                      'nombre_victima', dv_sub.nombre_victima,
                      'placa_victima', dv_sub.placa_victima,
                      'edad', dv_sub.edad,
                      'id_relacion_v', dv_sub.id_relacion_v
                    )
                  ), 
                  '[]'
                ) AS CHAR
              ) 
              FROM detalle_victimas_ocurrencia dv_sub 
              WHERE dv_sub.id_ocurrencia = o.id_ocurrencia
            ) AS victimas_json,

            (
              SELECT CAST(
                COALESCE(
                  JSON_ARRAYAGG(
                    JSON_OBJECT(
                      'id_detalle_agresor', da_sub.id_detalle_agresor,
                      'nombre_agresor', da_sub.nombre_agresor,
                      'placa_agresor', da_sub.placa_agresor,
                      'edad', da_sub.edad
                    )
                  ), 
                  '[]'
                ) AS CHAR
              ) 
              FROM detalle_agresores_ocurrencia da_sub 
              WHERE da_sub.id_ocurrencia = o.id_ocurrencia
            ) AS agresores_json,

            (SELECT CAST(JSON_ARRAYAGG(f.url_imagen) AS CHAR) 
             FROM foto_ocurrencia_registro f 
             WHERE f.id_ocurrencia = o.id_ocurrencia) AS fotos_json

        FROM ocurrencia_registro o
        LEFT JOIN usuarios_sistema us ON o.id_usuario = us.id_usuario 
        LEFT JOIN persona p ON us.id_persona = p.id_persona
        LEFT JOIN lugar l ON o.id_lugar = l.id_lugar
        LEFT JOIN via v ON l.id_via = v.id_via
        LEFT JOIN cuadra c ON l.id_cuadra = c.id_cuadra
        LEFT JOIN tipo_via tv ON v.id_tipo_via = tv.id_tipo_via
        INNER JOIN origen ori ON o.id_origen = ori.id_origen 
        LEFT JOIN cat_modalidad m ON o.id_modalidad = m.id
        LEFT JOIN ocurrencia_vehiculo_detalle ovd ON ovd.id_ocurrencia = o.id_ocurrencia
        LEFT JOIN sipcop_flota_municipal spf ON spf.id_unidad = ovd.id_unidad
        LEFT JOIN tipo_vehiculo tvh ON ovd.id_tipo_vehiculo = tvh.id_tipo_vehiculo
        LEFT JOIN cat_pnp pnp ON ovd.id_pnp = pnp.id_pnp
        LEFT JOIN tipo_patrullaje tp ON o.id_tipop = tp.id_tipop
        LEFT JOIN modalidad_patrullaje mp ON o.id_modalidadp = mp.id_modalidadp
        LEFT JOIN detalle_llamada_ocurrencia dlo ON o.id_ocurrencia = dlo.id_ocurrencia
        LEFT JOIN cat_modalidad cmod ON o.id_modalidad = cmod.id
        LEFT JOIN cat_especifica cesp ON cmod.especifica_id = cesp.id
        LEFT JOIN cat_generica cgen ON cesp.generica_id = cgen.id
        LEFT JOIN sipcop_resultado SR ON SR.id_resultado = o.id_resultado_real
        LEFT JOIN sipcop_medio SM ON SM.id_medio = o.id_medio_real
        LEFT JOIN sipcop_lugar SL ON SL.id_lugarsip = o.id_lugar_real
        LEFT JOIN sipcop_consecuencia SC ON SC.id_consecuencia = o.id_consecuencia_real

        LEFT JOIN pnp_agg ON pnp_agg.id_ocurrencia = o.id_ocurrencia
        LEFT JOIN vic_grouped v_grp ON v_grp.id_ocurrencia = o.id_ocurrencia
        LEFT JOIN agr_grouped a_grp ON a_grp.id_ocurrencia = o.id_ocurrencia
        LEFT JOIN foto_agg foto_agg ON foto_agg.id_ocurrencia = o.id_ocurrencia

        GROUP BY o.id_ocurrencia, o.fecha_reporte, o.estado, o.patrimonio_real, o.arresto_ciudadano, 
                 o.distancia_metros, o.codigo_seguimiento, o.fecha_evento, o.hora_alerta, 
                 o.hora_llegada, o.hora_repliegue, o.descripcion, o.unidad_encargada, o.referencia,
                 o.latitud_gps, o.longitud_gps, o.turnr, o.id_resultado_real, o.id_medio_real, 
                 o.id_lugar_real, o.id_consecuencia_real, o.id_origen, o.id_modalidad, o.id_tipop, o.id_modalidadp,
                 o.estado_involucrados, pnp_agg.pnp_datos, v_grp.victimas_nombres, v_grp.victimas_edades, 
                 v_grp.victimas_placas, v_grp.victimas_relacion, a_grp.agresores_nombres, a_grp.agresores_edades, 
                 a_grp.agresores_placas, foto_agg.total_fotos, foto_agg.foto_principal, foto_agg.foto_1, 
                 foto_agg.foto_2, foto_agg.foto_3, foto_agg.foto_4
        ORDER BY o.fecha_reporte DESC
    `;

    const [rows] = await connection.query(sql);

    const respuesta = rows.map((item) => {
      let listaFotosUrls = [];
      let listaVictimas = [];
      let listaAgresores = [];

      try {
        listaFotosUrls = item.fotos_json ? JSON.parse(item.fotos_json) : [];
      } catch (e) {
        listaFotosUrls = [];
      }

      try {
        listaVictimas = item.victimas_json
          ? JSON.parse(item.victimas_json)
          : [];
      } catch (e) {
        listaVictimas = [];
      }

      try {
        listaAgresores = item.agresores_json
          ? JSON.parse(item.agresores_json)
          : [];
      } catch (e) {
        listaAgresores = [];
      }

      const primeraVictima = listaVictimas.length > 0 ? listaVictimas[0] : {};
      const primerAgresor = listaAgresores.length > 0 ? listaAgresores[0] : {};

      return {
        ...item,
        victimas: listaVictimas,
        agresores: listaAgresores,
        nombre_victima: primeraVictima.nombre_victima || null,
        edad_victima: primeraVictima.edad || null,
        relacion_victima: primeraVictima.id_relacion_v || null,

        nombre_agresor: primerAgresor.nombre_agresor || null,
        edad_agresor: primerAgresor.edad || null,
        placa_agresor: primerAgresor.placa_agresor || null,

        identificado:
          listaVictimas.length > 0 || listaAgresores.length > 0
            ? "IDENTIFICADO"
            : "NO_IDENTIFICADO",
        pnp_completo: item.pnp_nombre_completo || "No asignado",
        fecha_evento: item.fecha_evento
          ? new Date(item.fecha_evento).toISOString().split("T")[0]
          : "S/F",
        tiene_fotos: (item.total_fotos || 0) > 0,
        fotos: listaFotosUrls,
        lista_fotos: listaFotosUrls,
      };
    });

    res.json(respuesta);
  } catch (error) {
    console.error("ERROR EN /ocurrencias/listar/exportarformatoseg:", error);
    res.status(500).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});



app.get("/ocurrencias/listar/tablasipcop-avanzadoSEG", async (req, res) => {
  try {
    const page = Math.max(1, parseInt(req.query.page || req.query.pagina, 10) || 1);
    const limit = Math.min(Math.max(1, parseInt(req.query.limit || req.query.limite, 10) || 25), 100);
    const offset = (page - 1) * limit;

    const idUsuario = req.query.id_usuario ? String(req.query.id_usuario).trim() : "";
    const fecRepInicio = req.query.fecha_reporte_inicio ? String(req.query.fecha_reporte_inicio).trim() : "";
    const fecRepFin = req.query.fecha_reporte_fin ? String(req.query.fecha_reporte_fin).trim() : "";
    const fecEvtInicio = req.query.fecha_evento_inicio ? String(req.query.fecha_evento_inicio).trim() : "";
    const fecEvtFin = req.query.fecha_evento_fin ? String(req.query.fecha_evento_fin).trim() : "";

    const modalidades = req.query.modalidades
      ? String(req.query.modalidades).split(",").map((m) => m.trim()).filter(Boolean)
      : [];
    const estados = req.query.estados
      ? String(req.query.estados).split(",").map((e) => e.trim()).filter(Boolean)
      : [];

    const patrimonioReal = req.query.patrimonio ? String(req.query.patrimonio).trim() : "";
    const arrestoCiudadano = req.query.arresto ? String(req.query.arresto).trim() : "";
    const tipoDelito = req.query.delito ? String(req.query.delito).trim() : "";

    const tieneFiltroReporte = Boolean(fecRepInicio && fecRepFin);
    const tieneFiltroEvento = Boolean(fecEvtInicio && fecEvtFin);
    const esConsultaPorDefecto =
      !tieneFiltroReporte &&
      !tieneFiltroEvento &&
      !idUsuario &&
      modalidades.length === 0 &&
      estados.length === 0 &&
      !patrimonioReal &&
      !arrestoCiudadano &&
      !tipoDelito;

    const ejecutarConsulta = async () => {
      const whereConditions = [];
      const paramsWhere = [];

      if (tieneFiltroReporte) {
        whereConditions.push("(o.fecha_reporte >= ? AND o.fecha_reporte <= ?)");
        paramsWhere.push(`${fecRepInicio} 00:00:00`, `${fecRepFin} 23:59:59`);
      }

      if (tieneFiltroEvento) {
        whereConditions.push("(o.fecha_evento BETWEEN ? AND ?)");
        paramsWhere.push(fecEvtInicio, fecEvtFin);
      }

      if (!tieneFiltroReporte && !tieneFiltroEvento) {
        // Hora exacta de Perú (evita el desfase de +5h de NOW() en Render UTC)
        whereConditions.push(
          "(o.fecha_reporte >= DATE_SUB(CONVERT_TZ(UTC_TIMESTAMP(), '+00:00', '-05:00'), INTERVAL 12 HOUR))"
        );
      }

      if (idUsuario) {
        whereConditions.push("(o.id_usuario = ?)");
        paramsWhere.push(idUsuario);
      }

      if (modalidades.length > 0) {
        const placeholders = modalidades.map(() => "?").join(",");
        whereConditions.push(`(m.nombre IN (${placeholders}))`);
        paramsWhere.push(...modalidades);
      }

      if (estados.length > 0) {
        const placeholders = estados.map(() => "?").join(",");
        whereConditions.push(`(o.estado IN (${placeholders}))`);
        paramsWhere.push(...estados);
      }

      if (patrimonioReal) {
        whereConditions.push("(o.patrimonio_real = ?)");
        paramsWhere.push(patrimonioReal);
      }

      if (arrestoCiudadano) {
        whereConditions.push("(o.arresto_ciudadano = ?)");
        paramsWhere.push(arrestoCiudadano);
      }

      if (tipoDelito === "robo_hurto") {
        whereConditions.push(
          "(LOWER(o.descripcion) LIKE '%robo%' OR LOWER(o.descripcion) LIKE '%hurto%')"
        );
      }

      const whereClause = "WHERE " + whereConditions.join(" AND ");
      const joinModalidadSiNecesario =
        modalidades.length > 0 ? "LEFT JOIN cat_modalidad m ON o.id_modalidad = m.id" : "";

      // Una sola consulta obtiene el conteo por estado y la suma total
      const countEstadosSql = `
        SELECT COALESCE(o.estado, 'SIN ESTADO') AS estado, COUNT(o.id_ocurrencia) AS cantidad
        FROM ocurrencia_registro o
        ${joinModalidadSiNecesario}
        ${whereClause}
        GROUP BY o.estado
      `;

      const sql = `
        SELECT 
          o.id_ocurrencia,
          DATE_FORMAT(o.fecha_reporte, '%d/%m/%Y %H:%i:%s') AS fecha_reporte,
          DATE_FORMAT(o.fecha_evento, '%d/%m/%Y') AS fecha_evento,
          o.hora_alerta,
          o.hora_llegada,
          o.hora_repliegue,
          o.distancia_metros,
          o.referencia,
          o.turno,
          o.turnr,
          o.turnrm,
          o.estado,
          o.patrimonio_real,
          o.arresto_ciudadano,
          o.codigo_seguimiento,
          o.descripcion AS ocurrencia_descripcion,
          o.estado_involucrados,
          o.tipo_servicio_global,
          CONCAT(o.latitud_gps, ' ', o.longitud_gps) AS coordenada,
          o.unidad_encargada,
          o.id_modalidad,
          o.id_resultado_real,
          o.id_medio_real,
          o.id_lugar_real,
          o.id_consecuencia_real,
          CONCAT(p.apellido_paterno, ' ', p.apellido_materno, ', ', p.nombres) AS persona_nombre_completo,
          p.documento_numero AS persona_dni,
          dlo.numero_telefono,
          dlo.nombre_informante,
          m.nombre AS modalidad_nombre,
          m.codigo AS codmod,
          cesp.nombre AS cat_especifica_nombre,
          cgen.nombre AS cat_generica_nombre,
          ori.descripcion AS origen_descripcion,
          tp.nombre AS tipo_patrullaje_nombre,
          mp.nombre AS mod_patrullaje_nombre,
          l.nombre_lugar,
          v.nombre_via AS via_nombre,
          c.numero_cuadra AS cuadra,
          CONCAT(COALESCE(tv.abreviatura, ''), ' ', COALESCE(v.nombre_via, ''), ' CDRA. ', COALESCE(c.numero_cuadra, '')) AS label,
          SR.descripcion AS resultado_des,
          SM.descripcion AS medio_des,
          SL.descripcion AS lugar_des,
          SC.descripcion AS consecuencia_des,
          tvh.descripcion AS vehiculo_tipo,
          spf.placa AS vehiculo_placa,
          IF(tvh.descripcion IS NOT NULL AND tvh.descripcion != '', 
            CONCAT(spf.placa, ' (', tvh.descripcion, ')'), 
            spf.placa
          ) AS placa_con_tipo,
          ovd.tipo_asignacion,
          (SELECT CONCAT_WS(' ', pnp_sub.grado, pnp_sub.nombres, pnp_sub.apellidos)
           FROM ocurrencia_vehiculo_detalle ovd_sub
           INNER JOIN cat_pnp pnp_sub ON ovd_sub.id_pnp = pnp_sub.id_pnp
           WHERE ovd_sub.id_ocurrencia = o.id_ocurrencia AND ovd_sub.id_pnp IS NOT NULL
           LIMIT 1
          ) AS pnp_nombre_completo,
          (SELECT COALESCE(JSON_ARRAYAGG(f.url_imagen), JSON_ARRAY()) 
           FROM foto_ocurrencia_registro f 
           WHERE f.id_ocurrencia = o.id_ocurrencia AND f.url_imagen IS NOT NULL
          ) AS fotos_json,
          (SELECT CAST(COALESCE(JSON_ARRAYAGG(JSON_OBJECT(
              'id_detalle_victima', dv_sub.id_detalle_victima,
              'nombre_victima', dv_sub.nombre_victima,
              'edad', dv_sub.edad,
              'placa_victima', dv_sub.placa_victima,
              'id_relacion_v', dv_sub.id_relacion_v
          )), '[]') AS CHAR)
           FROM detalle_victimas_ocurrencia dv_sub WHERE dv_sub.id_ocurrencia = o.id_ocurrencia
          ) AS victimas_json,
          (SELECT CAST(COALESCE(JSON_ARRAYAGG(JSON_OBJECT(
              'id_detalle_agresor', da_sub.id_detalle_agresor,
              'nombre_agresor', da_sub.nombre_agresor,
              'edad', da_sub.edad,
              'placa_agresor', da_sub.placa_agresor
          )), '[]') AS CHAR)
           FROM detalle_agresores_ocurrencia da_sub WHERE da_sub.id_ocurrencia = o.id_ocurrencia
          ) AS agresores_json
        FROM ocurrencia_registro o
        LEFT JOIN usuarios_sistema us ON o.id_usuario = us.id_usuario 
        LEFT JOIN persona p ON us.id_persona = p.id_persona
        LEFT JOIN lugar l ON o.id_lugar = l.id_lugar
        LEFT JOIN via v ON l.id_via = v.id_via
        LEFT JOIN cuadra c ON l.id_cuadra = c.id_cuadra
        LEFT JOIN tipo_via tv ON v.id_tipo_via = tv.id_tipo_via
        LEFT JOIN origen ori ON o.id_origen = ori.id_origen 
        LEFT JOIN cat_modalidad m ON o.id_modalidad = m.id
        LEFT JOIN cat_especifica cesp ON m.especifica_id = cesp.id
        LEFT JOIN cat_generica cgen ON cesp.generica_id = cgen.id
        LEFT JOIN tipo_patrullaje tp ON o.id_tipop = tp.id_tipop
        LEFT JOIN modalidad_patrullaje mp ON o.id_modalidadp = mp.id_modalidadp
        LEFT JOIN detalle_llamada_ocurrencia dlo ON o.id_ocurrencia = dlo.id_ocurrencia
        LEFT JOIN sipcop_resultado SR ON SR.id_resultado = o.id_resultado_real
        LEFT JOIN sipcop_medio SM ON SM.id_medio = o.id_medio_real
        LEFT JOIN sipcop_lugar SL ON SL.id_lugarsip = o.id_lugar_real
        LEFT JOIN sipcop_consecuencia SC ON SC.id_consecuencia = o.id_consecuencia_real
        LEFT JOIN ocurrencia_vehiculo_detalle ovd ON ovd.id_ocurrencia = o.id_ocurrencia
        LEFT JOIN sipcop_flota_municipal spf ON spf.id_unidad = ovd.id_unidad
        LEFT JOIN tipo_vehiculo tvh ON ovd.id_tipo_vehiculo = tvh.id_tipo_vehiculo
        ${whereClause}
        ORDER BY o.fecha_reporte DESC 
        LIMIT ? OFFSET ?
      `;

      const [[estadosRows], [rows]] = await Promise.all([
        db.query(countEstadosSql, paramsWhere),
        db.query(sql, [...paramsWhere, limit, offset]),
      ]);

      const conteosPorEstado = {};
      let totalRegistros = 0;
      for (const row of estadosRows) {
        const key = String(row.estado).toUpperCase();
        conteosPorEstado[key] = row.cantidad;
        totalRegistros += Number(row.cantidad) || 0;
      }

      const datosMapeados = rows.map((item) => {
        let fotos = [];
        let victimas = [];
        let agresores = [];
        try {
          fotos = typeof item.fotos_json === "string" ? JSON.parse(item.fotos_json || "[]") : (item.fotos_json || []);
        } catch (e) {}
        try {
          victimas = typeof item.victimas_json === "string" ? JSON.parse(item.victimas_json || "[]") : (item.victimas_json || []);
        } catch (e) {}
        try {
          agresores = typeof item.agresores_json === "string" ? JSON.parse(item.agresores_json || "[]") : (item.agresores_json || []);
        } catch (e) {}

        const primeraVictima = victimas.length > 0 ? victimas[0] : {};
        const primerAgresor = agresores.length > 0 ? agresores[0] : {};

        return {
          ...item,
          fotos,
          victimas,
          agresores,
          nombre_victima: primeraVictima.nombre_victima || "",
          edad_victima: primeraVictima.edad || "",
          relacion_victima: primeraVictima.id_relacion_v || null,
          nombre_agresor: primerAgresor.nombre_agresor || "",
          edad_agresor: primerAgresor.edad || "",
          placa_agresor: primerAgresor.placa_agresor || "",
          pnp_completo: item.pnp_nombre_completo || "No asignado",
          tiene_fotos: fotos.length > 0,
        };
      });

      return {
        success: true,
        total: totalRegistros,
        conteosPorEstado,
        es12Horas: !(tieneFiltroReporte || tieneFiltroEvento),
        paginaActual: page,
        registrosPorPagina: limit,
        data: datosMapeados,
      };
    };

    // Caché de 20s en la vista por defecto (absorbe picos de 500 usuarios sin saturar MySQL)
    if (esConsultaPorDefecto) {
      const cacheKey = `tablasipcop_12h_v${ocurrenciasCacheVersion}_p${page}_l${limit}`;
      const respuesta = await obtenerConCache(cacheKey, ejecutarConsulta, 20 * 1000);
      return res.json(respuesta);
    }

    const respuesta = await ejecutarConsulta();
    return res.json(respuesta);
  } catch (error) {
    console.error("ERROR EN LISTAR AVANZADO:", error);
    return res.status(500).json({ success: false, total: 0, data: [] });
  
  }




});

const REGEX_PATRIMONIO_POSITIVO =
  "(robo|robos|robando|rob[aá]ndole|robar|robaron|hurto|hurtos|hurtando|hurtaron|asalto|asaltos|asaltando|asaltaron|arrebato|arrebatos|arrebatando|arrebataron|raqueteo|sustracci[oó]n|sustrajeron|sustrayendo|sustra[ií]do|despojo|despojaron|autoparte|autopartes|tendero|tenderos|estafa|extorsi[oó]n|cogoteo|bujiazo|auto.?radio|emblemas)|espejos laterales|llevarse sus pertenencias|falt[aá]ndole|faltando le";

const REGEX_PATRIMONIO_EXCLUIR =
  "patrullaje sin fronteras|venta de licores|pudi[eé]ndose generar|ante cualquier intento|evitar (un |el |los )?robo|prevenir (un |el |los )?robo|olvido donde dejo|ventana[s]? abierta[s]?";

const SQL_SUBTIPO_PATRIMONIO = `
  CASE
    WHEN LOWER(COALESCE(o.descripcion, '')) REGEXP 'autoparte|espejo|emblema|auto.?radio|tim[oó]n|consola|bater[ií]a|auto manipulado|bujiazo' THEN 'Autopartes / Vehículo'
    WHEN LOWER(COALESCE(o.descripcion, '')) REGEXP 'celular|iphone|tel[eé]fono|equipo m[oó]vil' THEN 'Celular'
    WHEN LOWER(COALESCE(o.descripcion, '')) REGEXP 'tendero|mercader[ií]a|joyas|tienda|minimarket|metro|stradivarius|mass' THEN 'Hurto en Comercio / Tendero'
    WHEN LOWER(COALESCE(o.descripcion, '')) REGEXP 'bicicleta|moto|scooter' THEN 'Bicicleta / Vehículo menor'
    WHEN LOWER(COALESCE(o.descripcion, '')) REGEXP 'laptop|mochila|cartera|billetera|pertenencias' THEN 'Pertenencias / Laptop'
    WHEN LOWER(COALESCE(o.descripcion, '')) REGEXP 'domicilio|medidor' THEN 'Domicilio / Infraestructura'
    WHEN LOWER(COALESCE(o.descripcion, '')) REGEXP 'estafa|extorsi[oó]n' THEN 'Estafa / Extorsión'
    ELSE 'Otro hecho patrimonial'
  END
`;

app.get("/ocurrencias/listar/tablasipcop-avanzado", async (req, res) => {
  try {
    const page = Math.max(1, parseInt(req.query.page || req.query.pagina, 10) || 1);
    const limit = Math.min(Math.max(1, parseInt(req.query.limit || req.query.limite, 10) || 25), 100);
    const offset = (page - 1) * limit;

    const idUsuario = req.query.id_usuario ? String(req.query.id_usuario).trim() : "";
    const fecRepInicio = req.query.fecha_reporte_inicio ? String(req.query.fecha_reporte_inicio).trim() : "";
    const fecRepFin = req.query.fecha_reporte_fin ? String(req.query.fecha_reporte_fin).trim() : "";
    const fecEvtInicio = req.query.fecha_evento_inicio ? String(req.query.fecha_evento_inicio).trim() : "";
    const fecEvtFin = req.query.fecha_evento_fin ? String(req.query.fecha_evento_fin).trim() : "";

    const modalidades = req.query.modalidades
      ? String(req.query.modalidades).split(",").map((m) => m.trim()).filter(Boolean).sort()
      : [];
    const estados = req.query.estados
      ? String(req.query.estados).split(",").map((e) => e.trim()).filter(Boolean).sort()
      : [];

    const patrimonioReal = req.query.patrimonio ? String(req.query.patrimonio).trim() : "";
    const arrestoCiudadano = req.query.arresto ? String(req.query.arresto).trim() : "";
    const tipoDelito = req.query.delito ? String(req.query.delito).trim() : "";
    const subtipoFiltro = req.query.subtipo ? String(req.query.subtipo).trim() : "";

    const tieneFiltroReporte = Boolean(fecRepInicio && fecRepFin);
    const tieneFiltroEvento = Boolean(fecEvtInicio && fecEvtFin);

    const rangoTag = tieneFiltroReporte
      ? `rep_${fecRepInicio}_${fecRepFin}`
      : tieneFiltroEvento
        ? `evt_${fecEvtInicio}_${fecEvtFin}`
        : "12h";

    const cacheKey = [
      "avanzado",
      `v${ocurrenciasCacheVersion}`,
      rangoTag,
      `u_${idUsuario || "all"}`,
      `m_${modalidades.join("|") || "all"}`,
      `e_${estados.join("|") || "all"}`,
      `pat_${patrimonioReal || "all"}`,
      `arr_${arrestoCiudadano || "all"}`,
      `del_${tipoDelito || "all"}`,
      `sub_${subtipoFiltro || "all"}`,
      `p${page}`,
      `l${limit}`,
    ].join("_");

    const respuesta = await obtenerConCache(
      cacheKey,
      async () => {
        const whereConditions = [];
        const paramsWhere = [];

        if (tieneFiltroReporte) {
          whereConditions.push("(o.fecha_reporte >= ? AND o.fecha_reporte <= ?)");
          paramsWhere.push(`${fecRepInicio} 00:00:00`, `${fecRepFin} 23:59:59`);
        }

        if (tieneFiltroEvento) {
          whereConditions.push("(o.fecha_evento BETWEEN ? AND ?)");
          paramsWhere.push(fecEvtInicio, fecEvtFin);
        }

        if (!tieneFiltroReporte && !tieneFiltroEvento) {
          // Hora exacta de Perú (evita el desfase de +5h de NOW() en Render UTC)
          whereConditions.push(
            "(o.fecha_reporte >= DATE_SUB(CONVERT_TZ(UTC_TIMESTAMP(), '+00:00', '-05:00'), INTERVAL 12 HOUR))"
          );
        }

        if (idUsuario) {
          whereConditions.push("(o.id_usuario = ?)");
          paramsWhere.push(idUsuario);
        }

        if (modalidades.length > 0) {
          const placeholders = modalidades.map(() => "?").join(",");
          whereConditions.push(`(m.nombre IN (${placeholders}))`);
          paramsWhere.push(...modalidades);
        }

        if (estados.length > 0) {
          const placeholders = estados.map(() => "?").join(",");
          whereConditions.push(`(o.estado IN (${placeholders}))`);
          paramsWhere.push(...estados);
        }

        if (patrimonioReal) {
          whereConditions.push("(o.patrimonio_real = ?)");
          paramsWhere.push(patrimonioReal);
        }

        if (arrestoCiudadano) {
          whereConditions.push("(o.arresto_ciudadano = ?)");
          paramsWhere.push(arrestoCiudadano);
        }

        if (tipoDelito === "robo_hurto") {
          whereConditions.push(
            `(LOWER(COALESCE(o.descripcion, '')) REGEXP ? AND LOWER(COALESCE(o.descripcion, '')) NOT REGEXP ?)`
          );
          paramsWhere.push(REGEX_PATRIMONIO_POSITIVO, REGEX_PATRIMONIO_EXCLUIR);

          if (subtipoFiltro) {
            whereConditions.push(`(${SQL_SUBTIPO_PATRIMONIO}) = ?`);
            paramsWhere.push(subtipoFiltro);
          }
        }

        const whereClause = "WHERE " + whereConditions.join(" AND ");
        const joinModalidadSiNecesario =
          modalidades.length > 0 ? "LEFT JOIN cat_modalidad m ON o.id_modalidad = m.id" : "";

        const campoSubtipoSelect =
          tipoDelito === "robo_hurto"
            ? `${SQL_SUBTIPO_PATRIMONIO} AS subtipo_patrimonio,`
            : `NULL AS subtipo_patrimonio,`;

        // Una sola consulta obtiene el conteo por estado y la suma total
        const countEstadosSql = `
          SELECT COALESCE(o.estado, 'SIN ESTADO') AS estado, COUNT(o.id_ocurrencia) AS cantidad
          FROM ocurrencia_registro o
          ${joinModalidadSiNecesario}
          ${whereClause}
          GROUP BY o.estado
        `;

        const sql = `
          SELECT 
            o.id_ocurrencia,
            DATE_FORMAT(o.fecha_reporte, '%Y-%m-%d %H:%i:%s') AS fecha_reporte,
            DATE_FORMAT(o.fecha_evento, '%Y-%m-%d') AS fecha_evento,
            o.hora_alerta,
            o.hora_llegada,
            o.hora_repliegue,
            o.distancia_metros,
            o.referencia,
            o.turno,
            o.id_lugar,
            COALESCE(o.id_modalidad_inicial, o.id_modalidad) AS id_modalidad,
            o.unidad_encargada,
            o.descripcion AS ocurrencia_descripcion,
            o.codigo_seguimiento,
            o.estado,
            o.patrimonio_real,
            o.arresto_ciudadano,
            CONCAT(p.apellido_paterno, ' ', p.apellido_materno, ', ', p.nombres) AS persona_nombre_completo,
            p.documento_numero AS persona_dni,
            dlo.numero_telefono,
            dlo.nombre_informante,
            m.nombre AS modalidad_nombre,
            ori.descripcion AS origen_descripcion,
            tp.nombre AS tipo_patrullaje_nombre,
            l.nombre_lugar,
            v.nombre_via AS via_nombre,

            
            (SELECT CONCAT_WS(' ', pnp_sub.grado, pnp_sub.nombres, pnp_sub.apellidos)
             FROM ocurrencia_vehiculo_detalle ovd_sub
             INNER JOIN cat_pnp pnp_sub ON ovd_sub.id_pnp = pnp_sub.id_pnp
             WHERE ovd_sub.id_ocurrencia = o.id_ocurrencia AND ovd_sub.id_pnp IS NOT NULL
             LIMIT 1
            ) AS pnp_nombre_completo,
            (SELECT COALESCE(
                JSON_ARRAYAGG(
                  IF(tvh.descripcion IS NOT NULL AND tvh.descripcion != '', 
                     CONCAT(spf.placa, ' (', tvh.descripcion, ')'), 
                     spf.placa)
                ),
                JSON_ARRAY()
              )
             FROM ocurrencia_vehiculo_detalle ovd
             LEFT JOIN sipcop_flota_municipal spf ON spf.id_unidad = ovd.id_unidad
             LEFT JOIN tipo_vehiculo tvh ON ovd.id_tipo_vehiculo = tvh.id_tipo_vehiculo
             WHERE ovd.id_ocurrencia = o.id_ocurrencia
            ) AS vehiculos_json,
(SELECT COALESCE(
                JSON_ARRAYAGG(ent.nombre_entidad),
                JSON_ARRAY()
               )
             FROM detalle_entidades_ocurrencia deo
             INNER JOIN entidades ent ON deo.id_entidad = ent.id_entidad
             WHERE deo.id_ocurrencia = o.id_ocurrencia AND ent.estado = 1
            ) AS entidades_json,


            (SELECT COALESCE(JSON_ARRAYAGG(camar.nombre_camara), JSON_ARRAY()) 
             FROM detalle_camara_ocurrencia dcam 
             INNER JOIN camara camar ON dcam.id_camara = camar.id_camara 
             WHERE dcam.id_ocurrencia = o.id_ocurrencia
            ) AS camaras_json,
            (SELECT COALESCE(JSON_ARRAYAGG(f.url_imagen), JSON_ARRAY()) 
             FROM foto_ocurrencia_registro f 
             WHERE f.id_ocurrencia = o.id_ocurrencia AND f.url_imagen IS NOT NULL
            ) AS fotos_json
          FROM ocurrencia_registro o
          LEFT JOIN usuarios_sistema us ON o.id_usuario = us.id_usuario 
          LEFT JOIN persona p ON us.id_persona = p.id_persona
          LEFT JOIN lugar l ON o.id_lugar = l.id_lugar
          LEFT JOIN via v ON l.id_via = v.id_via
          LEFT JOIN origen ori ON o.id_origen = ori.id_origen 
          LEFT JOIN cat_modalidad m ON COALESCE(o.id_modalidad_inicial, o.id_modalidad) = m.id
          LEFT JOIN tipo_patrullaje tp ON o.id_tipop = tp.id_tipop
          LEFT JOIN detalle_llamada_ocurrencia dlo ON o.id_ocurrencia = dlo.id_ocurrencia
          ${whereClause}
          ORDER BY o.fecha_reporte DESC 
          LIMIT ? OFFSET ?
        `;
        const [[estadosRows], [rows]] = await Promise.all([
          db.query(countEstadosSql, paramsWhere),
          db.query(sql, [...paramsWhere, limit, offset]),
        ]);

        const conteosPorEstado = {};
        let totalRegistros = 0;
        for (const row of estadosRows) {
          const key = String(row.estado).toUpperCase();
          conteosPorEstado[key] = row.cantidad;
          totalRegistros += Number(row.cantidad) || 0;
        }

       const parseArr = (val) => {
          if (!val) return [];
          if (Array.isArray(val)) return val;
          try {
            const parsed = JSON.parse(val);
            return Array.isArray(parsed) ? parsed : [];
          } catch {
            return [];
          }
        };

        const datosMapeados = rows.map((item) => {
          const fotos = parseArr(item.fotos_json).filter((f) => f && f !== "null");
          const victimas = parseArr(item.victimas_json);
          const agresores = parseArr(item.agresores_json);
          const vehiculos = parseArr(item.vehiculos_json).filter(Boolean);
          const camaras = parseArr(item.camaras_json).filter(Boolean);

          const primeraVictima = victimas.length > 0 ? victimas[0] : {};
          const primerAgresor = agresores.length > 0 ? agresores[0] : {};

          return {
            ...item,
            fotos,
            victimas,
            agresores,
            vehiculos,
            camaras,
                
            placa_con_tipo: vehiculos.length > 0 ? vehiculos.join(", ") : "Sin dato",
            nombre_victima: primeraVictima.nombre_victima || "",
            edad_victima: primeraVictima.edad || "",
            relacion_victima: primeraVictima.id_relacion_v || null,
            nombre_agresor: primerAgresor.nombre_agresor || "",
            edad_agresor: primerAgresor.edad || "",
            placa_agresor: primerAgresor.placa_agresor || "",
            pnp_completo: item.pnp_nombre_completo || "No asignado",
            tiene_fotos: fotos.length > 0,
          };
        });

        return {
          success: true,
          total: totalRegistros,
          conteosPorEstado,
          es12Horas: !(tieneFiltroReporte || tieneFiltroEvento),
          paginaActual: page,
          registrosPorPagina: limit,
          data: datosMapeados,
        };
      },
      20 * 1000
    );

    return res.json(respuesta);
  } catch (error) {
    console.error("ERROR EN LISTAR AVANZADO:", error);
    return res.status(500).json({ success: false, total: 0, data: [] });
  }
});

app.get("/ocurrencias/listar/busqueda-rapida", async (req, res) => {
  try {
    const page = Math.max(1, parseInt(req.query.page || req.query.pagina, 10) || 1);
    const limit = Math.min(Math.max(1, parseInt(req.query.limit || req.query.limite, 10) || 25), 100);
    const offset = (page - 1) * limit;

    const normalizarFechaHora = (val, horaPorDefecto) => {
      if (!val) return "";
      const s = String(val).trim();
      if (/^\d{4}-\d{2}-\d{2}$/.test(s)) return `${s} ${horaPorDefecto}`;
      if (/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2})?$/.test(s)) {
        const limpio = s.replace("T", " ");
        return limpio.length === 16 ? `${limpio}:00` : limpio;
      }
      if (/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}$/.test(s)) return `${s}:00`;
      if (/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/.test(s)) return s;
      return "";
    };

    const fechaInicio = normalizarFechaHora(req.query.fecha_inicio, "00:00:00");
    const fechaFin = normalizarFechaHora(req.query.fecha_fin, "23:59:59");

    if (!fechaInicio || !fechaFin) {
      return res.status(400).json({
        success: false,
        message: "Debe seleccionar fecha y hora de ocurrencia de inicio y fin.",
        total: 0,
        data: [],
      });
    }

    const dInicio = new Date(`${fechaInicio.replace(" ", "T")}-05:00`);
    const dFin = new Date(`${fechaFin.replace(" ", "T")}-05:00`);

    if (Number.isNaN(dInicio.getTime()) || Number.isNaN(dFin.getTime()) || dInicio > dFin) {
      return res.status(400).json({
        success: false,
        message: "El rango de fecha y hora de ocurrencia es inválido.",
        total: 0,
        data: [],
      });
    }

    const DOS_DIAS_MS = 2 * 24 * 60 * 60 * 1000;
    if (dFin.getTime() - dInicio.getTime() > DOS_DIAS_MS) {
      return res.status(400).json({
        success: false,
        message: "El rango máximo permitido es de 2 días (48 horas).",
        total: 0,
        data: [],
      });
    }

    const soloFechaIni = fechaInicio.slice(0, 10);
    const soloFechaFin = fechaFin.slice(0, 10);
    const soloHoraIni = fechaInicio.slice(11, 19);
    const soloHoraFin = fechaFin.slice(11, 19);

    const qGeneral = req.query.q_general ? String(req.query.q_general).trim().slice(0, 120) : "";
    const qDatos = req.query.q_datos ? String(req.query.q_datos).trim().slice(0, 100) : "";
    const qModalidadTexto = req.query.q_modalidad ? String(req.query.q_modalidad).trim().slice(0, 100) : "";
    const qDireccion = req.query.q_direccion ? String(req.query.q_direccion).trim().slice(0, 100) : "";
    const qNombre = req.query.q_nombre ? String(req.query.q_nombre).trim().slice(0, 100) : "";

    const modalidades = req.query.modalidades
      ? String(req.query.modalidades).split(",").map((m) => m.trim()).filter(Boolean).sort()
      : [];

    const cacheKey = [
      "busqueda_rapida_v4",
      `v${ocurrenciasCacheVersion}`,
      `fi_${fechaInicio}`,
      `ff_${fechaFin}`,
      `qg_${qGeneral.toLowerCase() || "all"}`,
      `qp_${qDatos.toLowerCase() || "all"}`,
      `qm_${qModalidadTexto.toLowerCase() || "all"}`,
      `qd_${qDireccion.toLowerCase() || "all"}`,
      `qn_${qNombre.toLowerCase() || "all"}`,
      `m_${modalidades.join("|") || "all"}`,
      `p${page}`,
      `l${limit}`,
    ].join("_");

    const respuesta = await obtenerConCache(
      cacheKey,
      async () => {
        const whereConditions = [
          "(o.fecha_evento BETWEEN ? AND ?)",
          "(o.id_modalidad IS NULL OR o.id_modalidad <> 139)",
        ];
        const paramsWhere = [soloFechaIni, soloFechaFin];

        if (soloFechaIni === soloFechaFin) {
          whereConditions.push(
            "(COALESCE(NULLIF(TRIM(o.hora_alerta), ''), '00:00:00') BETWEEN ? AND ?)"
          );
          paramsWhere.push(soloHoraIni, soloHoraFin);
        } else {
          whereConditions.push(`(
            (o.fecha_evento = ? AND COALESCE(NULLIF(TRIM(o.hora_alerta), ''), '00:00:00') >= ?)
            OR (o.fecha_evento = ? AND COALESCE(NULLIF(TRIM(o.hora_alerta), ''), '00:00:00') <= ?)
            OR (o.fecha_evento > ? AND o.fecha_evento < ?)
          )`);
          paramsWhere.push(
            soloFechaIni,
            soloHoraIni,
            soloFechaFin,
            soloHoraFin,
            soloFechaIni,
            soloFechaFin
          );
        }

        if (qGeneral) {
          const likeG = `%${qGeneral}%`;
          whereConditions.push(`(
            o.codigo_seguimiento LIKE ?
            OR CAST(o.id_ocurrencia AS CHAR) LIKE ?
            OR o.descripcion LIKE ?
            OR o.referencia LIKE ?
            OR o.unidad_encargada LIKE ?
            OR o.hora_alerta LIKE ?
            OR o.hora_llegada LIKE ?
            OR o.hora_repliegue LIKE ?
            OR m.nombre LIKE ?
            OR l.nombre_lugar LIKE ?
            OR v.nombre_via LIKE ?
            OR CAST(c.numero_cuadra AS CHAR) LIKE ?
            OR CONCAT_WS(' ', p.nombres, p.apellido_paterno, p.apellido_materno) LIKE ?
            OR CONCAT_WS(' ', p.apellido_paterno, p.apellido_materno, p.nombres) LIKE ?
            OR p.documento_numero LIKE ?
            OR dlo.nombre_informante LIKE ?
            OR CAST(dlo.numero_telefono AS CHAR) LIKE ?
            OR ori.descripcion LIKE ?
            OR tp.nombre LIKE ?
            OR EXISTS (
              SELECT 1 FROM ocurrencia_vehiculo_detalle ovd_q
              LEFT JOIN sipcop_flota_municipal spf_q ON spf_q.id_unidad = ovd_q.id_unidad
              LEFT JOIN cat_pnp pnp_q ON ovd_q.id_pnp = pnp_q.id_pnp
              WHERE ovd_q.id_ocurrencia = o.id_ocurrencia
                AND (
                  spf_q.placa LIKE ?
                  OR CONCAT_WS(' ', pnp_q.grado, pnp_q.nombres, pnp_q.apellidos) LIKE ?
                )
            )
            OR EXISTS (
              SELECT 1 FROM detalle_camara_ocurrencia dcam_q
              INNER JOIN camara cam_q ON dcam_q.id_camara = cam_q.id_camara
              WHERE dcam_q.id_ocurrencia = o.id_ocurrencia AND cam_q.nombre_camara LIKE ?
            )
            OR EXISTS (
              SELECT 1 FROM detalle_entidades_ocurrencia deo_q
              INNER JOIN entidades ent_q ON deo_q.id_entidad = ent_q.id_entidad
              WHERE deo_q.id_ocurrencia = o.id_ocurrencia AND ent_q.nombre_entidad LIKE ?
            )
            OR EXISTS (
              SELECT 1 FROM detalle_victimas_ocurrencia dv_q
              WHERE dv_q.id_ocurrencia = o.id_ocurrencia
                AND (dv_q.nombre_victima LIKE ? OR dv_q.placa_victima LIKE ?)
            )
            OR EXISTS (
              SELECT 1 FROM detalle_agresores_ocurrencia da_q
              WHERE da_q.id_ocurrencia = o.id_ocurrencia
                AND (da_q.nombre_agresor LIKE ? OR da_q.placa_agresor LIKE ?)
            )
          )`);
          paramsWhere.push(
            likeG, likeG, likeG, likeG, likeG, likeG, likeG, likeG,
            likeG, likeG, likeG, likeG, likeG, likeG, likeG, likeG,
            likeG, likeG, likeG, likeG, likeG, likeG, likeG, likeG,
            likeG, likeG, likeG
          );
        }

        if (qDatos) {
          whereConditions.push("(o.descripcion LIKE ?)");
          paramsWhere.push(`%${qDatos}%`);
        }

        if (qModalidadTexto) {
          whereConditions.push("(m.nombre LIKE ?)");
          paramsWhere.push(`%${qModalidadTexto}%`);
        }

        if (modalidades.length > 0) {
          const placeholders = modalidades.map(() => "?").join(",");
          whereConditions.push(`(m.nombre IN (${placeholders}))`);
          paramsWhere.push(...modalidades);
        }

        if (qDireccion) {
          const likeDir = `%${qDireccion}%`;
          whereConditions.push(`(
            l.nombre_lugar LIKE ?
            OR v.nombre_via LIKE ?
            OR CAST(c.numero_cuadra AS CHAR) LIKE ?
            OR o.referencia LIKE ?
          )`);
          paramsWhere.push(likeDir, likeDir, likeDir, likeDir);
        }

        if (qNombre) {
          const likeNombre = `%${qNombre}%`;
          whereConditions.push(`(
            CONCAT_WS(' ', p.nombres, p.apellido_paterno, p.apellido_materno) LIKE ?
            OR CONCAT_WS(' ', p.apellido_paterno, p.apellido_materno, p.nombres) LIKE ?
            OR dlo.nombre_informante LIKE ?
            OR EXISTS (
              SELECT 1 FROM detalle_victimas_ocurrencia dv
              WHERE dv.id_ocurrencia = o.id_ocurrencia AND dv.nombre_victima LIKE ?
            )
            OR EXISTS (
              SELECT 1 FROM detalle_agresores_ocurrencia da
              WHERE da.id_ocurrencia = o.id_ocurrencia AND da.nombre_agresor LIKE ?
            )
          )`);
          paramsWhere.push(likeNombre, likeNombre, likeNombre, likeNombre, likeNombre);
        }

        const whereClause = "WHERE " + whereConditions.join(" AND ");

        const joinsCount = [
          qGeneral || modalidades.length > 0 || qModalidadTexto
            ? "LEFT JOIN cat_modalidad m ON o.id_modalidad = m.id"
            : "",
          qGeneral || qDireccion
            ? "LEFT JOIN lugar l ON o.id_lugar = l.id_lugar LEFT JOIN via v ON l.id_via = v.id_via LEFT JOIN cuadra c ON l.id_cuadra = c.id_cuadra"
            : "",
          qGeneral || qNombre
            ? "LEFT JOIN usuarios_sistema us ON o.id_usuario = us.id_usuario LEFT JOIN persona p ON us.id_persona = p.id_persona LEFT JOIN detalle_llamada_ocurrencia dlo ON o.id_ocurrencia = dlo.id_ocurrencia"
            : "",
          qGeneral
            ? "LEFT JOIN origen ori ON o.id_origen = ori.id_origen LEFT JOIN tipo_patrullaje tp ON o.id_tipop = tp.id_tipop"
            : "",
        ]
          .filter(Boolean)
          .join(" ");

        const countSql = `
          SELECT COUNT(o.id_ocurrencia) AS total
          FROM ocurrencia_registro o
          ${joinsCount}
          ${whereClause}
        `;

     const sql = `
          SELECT 
            o.id_ocurrencia,
            DATE_FORMAT(o.fecha_reporte, '%Y-%m-%d %H:%i:%s') AS fecha_reporte,
            DATE_FORMAT(o.fecha_evento, '%Y-%m-%d') AS fecha_evento,
            o.hora_alerta,
            o.hora_llegada,
            o.hora_repliegue,
            o.distancia_metros,
            o.referencia,
            o.turno,
            o.id_lugar,
            COALESCE(o.id_modalidad_inicial, o.id_modalidad) AS id_modalidad,
            o.unidad_encargada,
            o.descripcion AS ocurrencia_descripcion,
            o.codigo_seguimiento,
            o.estado,
            o.patrimonio_real,
            o.arresto_ciudadano,
            CONCAT_WS(' ', p.apellido_paterno, p.apellido_materno, p.nombres) AS persona_nombre_completo,
            p.documento_numero AS persona_dni,
            dlo.numero_telefono,
            dlo.nombre_informante,
            m.nombre AS modalidad_nombre,
            ori.descripcion AS origen_descripcion,
            tp.nombre AS tipo_patrullaje_nombre,
            l.nombre_lugar,
            v.nombre_via AS via_nombre,
            c.numero_cuadra AS cuadra,
            CONCAT(COALESCE(tv.abreviatura, ''), ' ', COALESCE(v.nombre_via, ''), ' CDRA. ', COALESCE(c.numero_cuadra, '')) AS label,
            (SELECT CONCAT_WS(' ', pnp_sub.grado, pnp_sub.nombres, pnp_sub.apellidos)
             FROM ocurrencia_vehiculo_detalle ovd_sub
             INNER JOIN cat_pnp pnp_sub ON ovd_sub.id_pnp = pnp_sub.id_pnp
             WHERE ovd_sub.id_ocurrencia = o.id_ocurrencia AND ovd_sub.id_pnp IS NOT NULL
             LIMIT 1
            ) AS pnp_nombre_completo,
            (SELECT COALESCE(
                JSON_ARRAYAGG(
                  IF(tvh.descripcion IS NOT NULL AND tvh.descripcion != '', 
                     CONCAT(spf.placa, ' (', tvh.descripcion, ')'), 
                     spf.placa)
                ),
                JSON_ARRAY()
              )
             FROM ocurrencia_vehiculo_detalle ovd
             LEFT JOIN sipcop_flota_municipal spf ON spf.id_unidad = ovd.id_unidad
             LEFT JOIN tipo_vehiculo tvh ON ovd.id_tipo_vehiculo = tvh.id_tipo_vehiculo
             WHERE ovd.id_ocurrencia = o.id_ocurrencia
            ) AS vehiculos_json,
            (SELECT COALESCE(
                JSON_ARRAYAGG(ent.nombre_entidad),
                JSON_ARRAY()
              )
             FROM detalle_entidades_ocurrencia deo
             INNER JOIN entidades ent ON deo.id_entidad = ent.id_entidad
             WHERE deo.id_ocurrencia = o.id_ocurrencia AND ent.estado = 1
            ) AS entidades_json,
            (SELECT COALESCE(JSON_ARRAYAGG(camar.nombre_camara), JSON_ARRAY()) 
             FROM detalle_camara_ocurrencia dcam 
             INNER JOIN camara camar ON dcam.id_camara = camar.id_camara 
             WHERE dcam.id_ocurrencia = o.id_ocurrencia
            ) AS camaras_json,
            (SELECT COALESCE(JSON_ARRAYAGG(f.url_imagen), JSON_ARRAY()) 
             FROM foto_ocurrencia_registro f 
             WHERE f.id_ocurrencia = o.id_ocurrencia AND f.url_imagen IS NOT NULL
            ) AS fotos_json,
            (SELECT CAST(COALESCE(JSON_ARRAYAGG(JSON_OBJECT(
                'id_detalle_victima', dv_sub.id_detalle_victima,
                'nombre_victima', dv_sub.nombre_victima,
                'edad', dv_sub.edad,
                'placa_victima', dv_sub.placa_victima,
                'id_relacion_v', dv_sub.id_relacion_v
            )), '[]') AS CHAR)
             FROM detalle_victimas_ocurrencia dv_sub WHERE dv_sub.id_ocurrencia = o.id_ocurrencia
            ) AS victimas_json,
            (SELECT CAST(COALESCE(JSON_ARRAYAGG(JSON_OBJECT(
                'id_detalle_agresor', da_sub.id_detalle_agresor,
                'nombre_agresor', da_sub.nombre_agresor,
                'edad', da_sub.edad,
                'placa_agresor', da_sub.placa_agresor
            )), '[]') AS CHAR)
             FROM detalle_agresores_ocurrencia da_sub WHERE da_sub.id_ocurrencia = o.id_ocurrencia
            ) AS agresores_json
          FROM ocurrencia_registro o
          LEFT JOIN usuarios_sistema us ON o.id_usuario = us.id_usuario 
          LEFT JOIN persona p ON us.id_persona = p.id_persona
          LEFT JOIN lugar l ON o.id_lugar = l.id_lugar
          LEFT JOIN via v ON l.id_via = v.id_via
          LEFT JOIN cuadra c ON l.id_cuadra = c.id_cuadra
          LEFT JOIN tipo_via tv ON v.id_tipo_via = tv.id_tipo_via
          LEFT JOIN origen ori ON o.id_origen = ori.id_origen 
          LEFT JOIN cat_modalidad m ON COALESCE(o.id_modalidad_inicial, o.id_modalidad) = m.id
          LEFT JOIN tipo_patrullaje tp ON o.id_tipop = tp.id_tipop
          LEFT JOIN detalle_llamada_ocurrencia dlo ON o.id_ocurrencia = dlo.id_ocurrencia
          ${whereClause}
          ORDER BY o.fecha_evento DESC, o.hora_alerta DESC
          LIMIT ? OFFSET ?
        `;

        const [[countRows], [rows]] = await Promise.all([
          db.query(countSql, paramsWhere),
          db.query(sql, [...paramsWhere, limit, offset]),
        ]);

        const totalRegistros = Number(countRows?.[0]?.total) || 0;

        const parseArr = (val) => {
          if (!val) return [];
          if (Array.isArray(val)) return val;
          try {
            const parsed = JSON.parse(val);
            return Array.isArray(parsed) ? parsed : [];
          } catch {
            return [];
          }
        };

        const datosMapeados = rows.map((item) => {
          const fotos = parseArr(item.fotos_json).filter((f) => f && f !== "null");
          const victimas = parseArr(item.victimas_json);
          const agresores = parseArr(item.agresores_json);
          const vehiculos = parseArr(item.vehiculos_json).filter(Boolean);
          const camaras = parseArr(item.camaras_json).filter(Boolean);
          const entidades = parseArr(item.entidades_json).filter(Boolean);

          const primeraVictima = victimas.length > 0 ? victimas[0] : {};
          const primerAgresor = agresores.length > 0 ? agresores[0] : {};

          return {
            ...item,
            fotos,
            victimas,
            agresores,
            vehiculos,
            camaras,
            entidades,
            placa_con_tipo: vehiculos.length > 0 ? vehiculos.join(", ") : "Sin dato",
            nombre_victima: primeraVictima.nombre_victima || "",
            edad_victima: primeraVictima.edad || "",
            relacion_victima: primeraVictima.id_relacion_v || null,
            nombre_agresor: primerAgresor.nombre_agresor || "",
            edad_agresor: primerAgresor.edad || "",
            placa_agresor: primerAgresor.placa_agresor || "",
            pnp_completo: item.pnp_nombre_completo || "No asignado",
            tiene_fotos: fotos.length > 0,
          };
        });

        return {
          success: true,
          total: totalRegistros,
          paginaActual: page,
          registrosPorPagina: limit,
          data: datosMapeados,
        };
      },
      30 * 1000
    );

    return res.json(respuesta);
  } catch (error) {
    console.error("ERROR EN BUSQUEDA RAPIDA:", error);
    return res.status(500).json({ success: false, total: 0, data: [] });
  }
});

// Endpoint Integrado: Apertura de Turno con Odómetro y Checklist Obligatorio
app.post("/api/vehiculo/iniciar-servicio-checklist", async (req, res) => {
  const {
    id_ocurrencia,
    id_tipo_vehiculo,
    id_unidad,
    odometro_inicial,
    checklist,
  } = req.body;
  // Estructura esperada de 'checklist': [{ id_item: 1, esta_conforme: 1, observacion: '' }, ...]

  // Validaciones estrictas de inicio
  if (!odometro_inicial) {
    return res.status(400).json({
      error: "El odómetro inicial es requerido para iniciar la guardia.",
    });
  }
  if (!checklist || checklist.length === 0) {
    return res.status(400).json({
      error: "Debe completar el checklist de conformidad física de la unidad.",
    });
  }

  const connection = await db.getConnection();
  try {
    // Iniciamos una transacción atómica para proteger la consistencia de los datos
    await connection.beginTransaction();

    // 1. Registrar la apertura del uso del vehículo (Activa el Trigger de control horario)
    const queryDetalle = `
            INSERT INTO ocurrencia_vehiculo_detalle (id_ocurrencia, id_tipo_vehiculo, id_unidad, odometro_inicial)
            VALUES (?, ?, ?, ?)
        `;
    const [resultDetalle] = await connection.execute(queryDetalle, [
      id_ocurrencia,
      id_tipo_vehiculo,
      id_unidad,
      odometro_inicial,
    ]);
    const id_detalle = resultDetalle.insertId;

    // 2. Procesar el Checklist de conformidad recibido desde el dispositivo móvil
    const queryChecklist = `
            INSERT INTO ocurrencia_vehiculo_checklist (id_detalle, id_item, esta_conforme, observacion)
            VALUES (?, ?, ?, ?)
        `;

    let unidad_con_fallas = false;

    for (const item of checklist) {
      if (item.esta_conforme === 0) {
        unidad_con_fallas = true;
      }
      await connection.execute(queryChecklist, [
        id_detalle,
        item.id_item,
        item.esta_conforme,
        item.observacion || null,
      ]);
    }

    // 3. Evaluar el estado según las condiciones de la unidad recibida
    if (unidad_con_fallas) {
      // Marcamos este nuevo inicio como OBSERVADO
      await connection.execute(
        `UPDATE ocurrencia_vehiculo_detalle SET estado_cierre = 'OBSERVADO' WHERE id_detalle = ?`,
        [id_detalle],
      );

      // Forzamos el cierre del turno anterior como PENDIENTE_AUDITORIA para deslindar responsabilidades por daños
      const queryAuditarAnterior = `
                UPDATE ocurrencia_vehiculo_detalle 
                SET estado_cierre = 'PENDIENTE_AUDITORIA' 
                WHERE id_unidad = ? AND id_detalle != ?
                ORDER BY fecha_asignacion DESC LIMIT 1
            `;
      await connection.execute(queryAuditarAnterior, [id_unidad, id_detalle]);
    }

    // Si todo marchó bien, guardamos definitivamente en la BD
    await connection.commit();

    res.status(200).json({
      success: true,
      message: "Apertura de servicio y checklist guardados exitosamente.",
      id_detalle,
      alerta_auditoria: unidad_con_fallas,
    });
  } catch (error) {
    // En caso de cualquier error en el bucle o inserción, revertimos todo para evitar registros huérfanos
    await connection.rollback();
    res.status(500).json({ error: error.message });
  } finally {
    connection.release();
  }
});

//mas integrado falta checjkit solo esta odometro
app.post("/api/vehiculo/iniciar-servicio-checklists", async (req, res) => {
  let connection;
  let uploadedPublicIds = []; // Control para revertir subidas a Cloudinary si hay rollback

  try {
    console.log(
      "📩 PETICIÓN RECIBIDA (Checklist + Ocurrencia Step 1):",
      req.body,
    );

    const {
      // Datos del Step 1 / Ocurrencia Principal
      id_usuario,
      id_lugar,
      id_modalidad,
      id_origen,
      id_camara,
      id_tipop,
      id_modalidadp,
      descripcion,
      hora_alerta,
      hora_llegada,
      hora_repliegue,
      latitud_gps,
      longitud_gps,
      nombre_punto_gps,
      referencia,
      unidad_encargada,
      fecha_evento,
      grupo,
      fotos,
      vehiculos_detalle,
      id_personal_ids, // Array de IDs de personal de apoyo
      detalle_llamada, // Objeto: { numero_telefono, nombre_informante }
      agresores_detalle, // Array de objetos de agresores
      victimas_detalle, // Array de objetos de víctimas

      // NOTA: Si manejas campos adicionales del Checklist (ej. kilometraje, nivel_combustible, etc.),
      // agrégalos aquí abajo para utilizarlos en sus respectivas tablas si es necesario.
    } = req.body;

    connection = await db.getConnection();
    await connection.beginTransaction();

    // ==========================================
    // 1. INSERTAR OCURRENCIA PRINCIPAL
    // ==========================================
    const sqlOcurrencia = `INSERT INTO ocurrencia_registro (
            descripcion, hora_alerta, hora_llegada, hora_repliegue, 
            id_lugar, id_usuario, id_modalidad, id_origen,
            id_tipop, id_modalidadp, latitud_gps, longitud_gps, 
            nombre_punto_gps, referencia, unidad_encargada, 
            fecha_reporte, fecha_evento, estado, grupo
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW(), ?, 'PENDIENTE', ?)`;

    const [resOcurrencia] = await connection.query(sqlOcurrencia, [
      descripcion,
      hora_alerta || null,
      hora_llegada || null,
      hora_repliegue || null,
      id_lugar,
      id_usuario,
      id_modalidad,
      id_origen,
      id_tipop || null,
      id_modalidadp || null,
      latitud_gps || 0,
      longitud_gps || 0,
      nombre_punto_gps || "",
      referencia || "",
   unidad_encargada || null,
      fecha_evento,
      grupo,
    ]);

    const id_nueva_ocurrencia = resOcurrencia.insertId;
    console.log(`✨ Ocurrencia registrada con ID: ${id_nueva_ocurrencia}`);

    // ==========================================
    // 2. INSERTAR DETALLE DE CÁMARAS
    // ==========================================
    if (id_camara) {
      let idsCam = Array.isArray(id_camara)
        ? id_camara
        : typeof id_camara === "string"
          ? id_camara.split(",")
          : [];
      const idsCamLimpios = idsCam
        .map((id) => parseInt(id))
        .filter((id) => !isNaN(id));

      if (idsCamLimpios.length > 0) {
        const valuesCamara = idsCamLimpios.map((camId) => [
          id_nueva_ocurrencia,
          camId,
        ]);
        await connection.query(
          "INSERT INTO detalle_camara_ocurrencia (id_ocurrencia, id_camara) VALUES ?",
          [valuesCamara],
        );
        console.log(`🎥 ${idsCamLimpios.length} cámaras vinculadas.`);
      }
    }

    // ==========================================
    // 3. INSERTAR PERSONAL DE APOYO
    // ==========================================
    if (id_personal_ids) {
      let idsPers = Array.isArray(id_personal_ids)
        ? id_personal_ids
        : typeof id_personal_ids === "string"
          ? id_personal_ids.split(",")
          : [];
      const idsPersLimpios = idsPers
        .map((id) => parseInt(id))
        .filter((id) => !isNaN(id));

      if (idsPersLimpios.length > 0) {
        const valuesPersonal = idsPersLimpios.map((persId) => [
          id_nueva_ocurrencia,
          persId,
        ]);
        await connection.query(
          "INSERT INTO personal_ocurrencia (id_ocurrencia, id_persona) VALUES ?",
          [valuesPersonal],
        );
        console.log(`👮 ${idsPersLimpios.length} agentes de apoyo vinculados.`);
      }
    }

    // ==========================================
    // 4. INSERTAR VEHÍCULOS DEL DETALLE
    // ==========================================
    // ==========================================
    // 4. INSERTAR VEHÍCULOS DEL DETALLE + AUDITORÍA DE RELEVO
    // ==========================================
    if (vehiculos_detalle && vehiculos_detalle.length > 0) {
      for (const v of vehiculos_detalle) {
        const id_unidad = v.id_unidad;
        const odometro_inicial = v.odometro_inicial
          ? parseInt(v.odometro_inicial)
          : 0;
        const id_tipo_vehiculo = v.id_tipo_vehiculo || 2; // Por defecto 2 (Camioneta)

        // ─── A. CALCULAR EL TURNO EN TIEMPO REAL (REEMPLAZO DEL TRIGGER) ───
        const ahora = new Date();
        const hora_actual = ahora.toTimeString().split(" ")[0]; // Formato "HH:MM:SS"
        let turno_calculado = "NOCHE";

        if (id_tipo_vehiculo === 1) {
          // MOTOCICLETA
          if (hora_actual >= "05:30:00" && hora_actual < "13:30:00")
            turno_calculado = "MAÑANA";
          else if (hora_actual >= "13:30:00" && hora_actual < "20:30:00")
            turno_calculado = "TARDE";
        } else {
          // CAMIONETA O SCOOTER
          if (hora_actual >= "06:30:00" && hora_actual < "14:30:00")
            turno_calculado = "MAÑANA";
          else if (hora_actual >= "14:30:00" && hora_actual < "21:30:00")
            turno_calculado = "TARDE";
        }

        // ─── B. BUSCAR REGISTRO ANTERIOR ABIERTO (REEMPLAZO DEL TRIGGER) ───
        const sqlBuscarAnt = `
            SELECT id_detalle, odometro_inicial, fecha_asignacion 
            FROM ocurrencia_vehiculo_detalle
            WHERE id_unidad = ? AND odometro_final IS NULL
            ORDER BY fecha_asignacion DESC LIMIT 1`;

        const [registrosAnt] = await connection.query(sqlBuscarAnt, [
          id_unidad,
        ]);

        if (registrosAnt.length > 0) {
          const ant = registrosAnt[0];
          const fecha_ant = new Date(ant.fecha_asignacion);
          const horas_transcurridas = Math.abs(ahora - fecha_ant) / 36e5; // Diferencia en horas flotantes

          // Si está dentro del rango normal de relevo continuo (<= 10 horas)
          if (horas_transcurridas <= 10) {
            if (odometro_inicial >= ant.odometro_inicial) {
              // Kilometraje coherente -> Se cierra el servicio anterior limpio
              await connection.query(
                `UPDATE ocurrencia_vehiculo_detalle SET odometro_final = ?, estado_cierre = 'REGISTRADO' WHERE id_detalle = ?`,
                [odometro_inicial, ant.id_detalle],
              );
            } else {
              // Alerta kilometraje menor -> Pasa a revisión de auditoría
              await connection.query(
                `UPDATE ocurrencia_vehiculo_detalle SET estado_cierre = 'PENDIENTE_AUDITORIA' WHERE id_detalle = ?`,
                [ant.id_detalle],
              );
            }
          } else {
            // Pasaron más de 10 horas -> Se le olvidó cerrar turno
            await connection.query(
              `UPDATE ocurrencia_vehiculo_detalle SET estado_cierre = 'PENDIENTE_AUDITORIA' WHERE id_detalle = ?`,
              [ant.id_detalle],
            );
          }
        }

        // ─── C. INSERTAR EL NUEVO REGISTRO LIMPIO DE FORMA SEGURA ───
        await connection.query(
          `INSERT INTO ocurrencia_vehiculo_detalle 
            (id_ocurrencia, id_tipo_vehiculo, id_unidad, tipo_asignacion, id_pnp, odometro_inicial, fecha_asignacion) 
            VALUES (?, ?, ?, ?, ?, ?, NOW())`,
          [
            id_nueva_ocurrencia,
            id_tipo_vehiculo,
            id_unidad,
            turno_calculado,
            v.id_pnp || null,
            odometro_inicial,
          ],
        );
      }
      console.log(
        `🚗 ${vehiculos_detalle.length} vehículos procesados y auditados desde Node.js con éxito.`,
      );
    }

    // ==========================================
    // 5. PROCESAR SUBIDA DE FOTOS A CLOUDINARY
    // ==========================================
    if (fotos && Array.isArray(fotos) && fotos.length > 0) {
      const uploadPromises = fotos
        .filter((f) => f && f.base64_data)
        .map((f) => {
          const fileStr = f.base64_data.startsWith("data:")
            ? f.base64_data
            : `data:image/jpeg;base64,${f.base64_data}`;

          return cloudinary.uploader
            .upload(fileStr, {
              upload_preset: "renderizado",
              chunk_size: 6000000, // Bloques de 6MB para archivos pesados
            })
            .catch((err) => {
              console.error(
                "❌ Error subiendo una foto individual a Cloudinary:",
                err.message,
              );
              return null;
            });
        });

      const uploadResultsRaw = await Promise.all(uploadPromises);
      const uploadResults = uploadResultsRaw.filter((r) => r !== null);

      if (uploadResults.length > 0) {
        uploadedPublicIds = uploadResults.map((r) => r.public_id);

        const photoValues = uploadResults.map((r) => [
          id_nueva_ocurrencia,
          r.secure_url,
          r.public_id,
        ]);

        await connection.query(
          "INSERT INTO foto_ocurrencia_registro (id_ocurrencia, url_imagen, public_id) VALUES ?",
          [photoValues],
        );
        console.log(
          `📸 ${uploadResults.length} fotos subidas y registradas con éxito.`,
        );
      }
    }

    // ==========================================
    // 6. INSERTAR DETALLE DE LLAMADA
    // ==========================================
    if (detalle_llamada && detalle_llamada.numero_telefono) {
      await connection.query(
        "INSERT INTO detalle_llamada_ocurrencia (id_ocurrencia, numero_telefono, nombre_informante) VALUES (?, ?, ?)",
        [
          id_nueva_ocurrencia,
          detalle_llamada.numero_telefono,
          detalle_llamada.nombre_informante || "Anónimo",
        ],
      );
      console.log(`📞 Detalle de llamada registrado.`);
    }

    // ==========================================
    // 7. INSERTAR DETALLE DE AGRESORES
    // ==========================================
    if (
      agresores_detalle &&
      Array.isArray(agresores_detalle) &&
      agresores_detalle.length > 0
    ) {
      const valuesAgresores = agresores_detalle.map((a) => [
        id_nueva_ocurrencia,
        a.nombre_agresor || "N.N.",
        a.id_tipo_vehiculo || null,
        a.placa_agresor || null,
      ]);
      await connection.query(
        "INSERT INTO detalle_agresores_ocurrencia (id_ocurrencia, nombre_agresor, id_tipo_vehiculo, placa_agresor) VALUES ?",
        [valuesAgresores],
      );
      console.log(`⚠️ ${agresores_detalle.length} agresores registrados.`);
    }

    // ==========================================
    // 8. INSERTAR DETALLE DE VÍCTIMAS
    // ==========================================
    if (
      victimas_detalle &&
      Array.isArray(victimas_detalle) &&
      victimas_detalle.length > 0
    ) {
      const valuesVictimas = victimas_detalle.map((v) => [
        id_nueva_ocurrencia,
        v.nombre_victima || "N.N.",
        v.id_tipo_vehiculo || null,
        v.placa_victima || null,
        v.id_relacion_v || null,
      ]);
      await connection.query(
        "INSERT INTO detalle_victimas_ocurrencia (id_ocurrencia, nombre_victima, id_tipo_vehiculo, placa_victima, id_relacion_v) VALUES ?",
        [valuesVictimas],
      );
      console.log(`👤 ${victimas_detalle.length} víctimas registradas.`);
    }

    // Finaliza la transacción de forma exitosa
    await connection.commit();
    res.status(201).json({
      success: true,
      message:
        "Servicio iniciado y datos de ocurrencia consolidados correctamente.",
      id: id_nueva_ocurrencia,
    });
  } catch (error) {
    // Si hay error, revertimos la base de datos
    if (connection) await connection.rollback();
    console.error("🔴 ERROR EN INICIAR SERVICIO-CHECKLIST:", error.message);

    // Limpieza preventiva de imágenes en Cloudinary si falló la DB
    if (uploadedPublicIds.length > 0) {
      console.log(
        "🧹 Limpiando imágenes subidas a Cloudinary por error en transacción...",
      );
      for (const pId of uploadedPublicIds) {
        await cloudinary.uploader
          .destroy(pId)
          .catch((oerr) =>
            console.error("Error borrando huérfana:", oerr.message),
          );
      }
    }

    res.status(400).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});
//completo vericicar
app.get("/catalogos/checklist-items", async (req, res) => {
  let connection;
  try {
    connection = await db.getConnection();

    // Consulta simple para traer todos los activos
    const sql = `
            SELECT id_item, componente AS nombre_item 
            FROM checklist_items 
            WHERE estado_activo = 1
        `;

    const [rows] = await connection.query(sql);
    res.json(rows);
  } catch (error) {
    console.error("Error en checklist:", error);
    res.status(500).json([]);
  } finally {
    if (connection) connection.release();
  }
});
app.get("/catalogos/checklist-itemsfiltro", async (req, res) => {
  const { id_tipo_vehiculo } = req.query;

  if (!id_tipo_vehiculo) {
    return res
      .status(400)
      .json({ error: "Falta el parámetro id_tipo_vehiculo" });
  }

  let connection;
  try {
    connection = await db.getConnection();
    const sql = `
            SELECT id_item, componente AS nombre_item 
            FROM checklist_items 
            WHERE estado_activo = 1 AND id_tipo_vehiculo = ?
        `;

    const [rows] = await connection.query(sql, [id_tipo_vehiculo]);
    res.json(rows);
  } catch (error) {
    console.error("Error en checklist:", error);
    res.status(500).json([]);
  } finally {
    if (connection) connection.release();
  }
});
app.get("/catalogos/checklist-itemsfiltro1", async (req, res) => {
  const { id_tipo_vehiculo } = req.query;
  if (!id_tipo_vehiculo) {
    return res.status(400).json({ error: "Falta el parámetro id_tipo_vehiculo" });
  }

  try {
    const rows = await obtenerConCache(`cat_checklist_f1_${id_tipo_vehiculo}`, async () => {
      const [r] = await db.query(
        `SELECT cc.id_categoria, cc.nombre_categoria, c.id_item, c.componente AS nombre_item 
         FROM checklist_items AS c 
         INNER JOIN checklist_categorias AS cc ON cc.id_categoria = c.id_categoria 
         WHERE c.estado_activo = 1 AND id_tipo_vehiculo = ?
         ORDER BY cc.nombre_categoria, c.componente`,
        [id_tipo_vehiculo]
      );
      return r;
    });
    res.json(rows);
  } catch (error) {
    console.error("Error en checklist:", error);
    res.status(500).json([]);
  }
});
app.post("/api/vehiculo/iniciar-servicio-checkcompleto", async (req, res) => {
  let connection;
  let uploadedPublicIds = []; // Control para revertir subidas a Cloudinary si hay rollback

  try {
    console.log(
      "📩 PETICIÓN RECIBIDA (Checklist + Ocurrencia Step 1):",
      req.body,
    );

    const {
      // Datos del Step 1 / Ocurrencia Principal
      id_usuario,
      id_lugar,
      id_modalidad,
      id_origen,
      id_camara,
      id_tipop,
      id_modalidadp,
      descripcion,
      hora_alerta,
      hora_llegada,
      hora_repliegue,
      latitud_gps,
      longitud_gps,
      nombre_punto_gps,
      referencia,
      unidad_encargada,
      fecha_evento,
      grupo,
      fotos,
      vehiculos_detalle,
      id_personal_ids, // Array de IDs de personal de apoyo
      detalle_llamada, // Objeto: { numero_telefono, nombre_informante }
      agresores_detalle, // Array de objetos de agresores
      victimas_detalle, // Array de objetos de víctimas

      // NOTA: Si manejas campos adicionales del Checklist (ej. kilometraje, nivel_combustible, etc.),
      // agrégalos aquí abajo para utilizarlos en sus respectivas tablas si es necesario.
    } = req.body;

    connection = await db.getConnection();
    await connection.beginTransaction();
const fechaReportePeru = new Date().toLocaleString("sv-SE", { timeZone: "America/Lima" });
  
    // ==========================================
    // 1. INSERTAR OCURRENCIA PRINCIPAL
    // ==========================================
    const sqlOcurrencia = `INSERT INTO ocurrencia_registro (
            descripcion, hora_alerta, hora_llegada, hora_repliegue, 
            id_lugar, id_usuario, id_modalidad, id_origen,
            id_tipop, id_modalidadp, latitud_gps, longitud_gps, 
            nombre_punto_gps, referencia, unidad_encargada, 
            fecha_reporte, fecha_evento, estado, grupo
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDIENTE', ?)`;

    const [resOcurrencia] = await connection.query(sqlOcurrencia, [
      descripcion,
      hora_alerta || null,
      hora_llegada || null,
      hora_repliegue || null,
      id_lugar,
      id_usuario,
      id_modalidad,
      id_origen,
      id_tipop || null,
      id_modalidadp || null,
      latitud_gps || 0,
      longitud_gps || 0,
      nombre_punto_gps || "",
      referencia || "",
   unidad_encargada || null,
      fechaReportePeru,// 17
      fecha_evento,
      grupo,
    ]);

    const id_nueva_ocurrencia = resOcurrencia.insertId;
    console.log(`✨ Ocurrencia registrada con ID: ${id_nueva_ocurrencia}`);

    // ==========================================
    // 2. INSERTAR DETALLE DE CÁMARAS
    // ==========================================
    if (id_camara) {
      let idsCam = Array.isArray(id_camara)
        ? id_camara
        : typeof id_camara === "string"
          ? id_camara.split(",")
          : [];
      const idsCamLimpios = idsCam
        .map((id) => parseInt(id))
        .filter((id) => !isNaN(id));

      if (idsCamLimpios.length > 0) {
        const valuesCamara = idsCamLimpios.map((camId) => [
          id_nueva_ocurrencia,
          camId,
        ]);
        await connection.query(
          "INSERT INTO detalle_camara_ocurrencia (id_ocurrencia, id_camara) VALUES ?",
          [valuesCamara],
        );
        console.log(`🎥 ${idsCamLimpios.length} cámaras vinculadas.`);
      }
    }

    // ==========================================
    // 3. INSERTAR PERSONAL DE APOYO
    // ==========================================
    if (id_personal_ids) {
      let idsPers = Array.isArray(id_personal_ids)
        ? id_personal_ids
        : typeof id_personal_ids === "string"
          ? id_personal_ids.split(",")
          : [];
      const idsPersLimpios = idsPers
        .map((id) => parseInt(id))
        .filter((id) => !isNaN(id));

      if (idsPersLimpios.length > 0) {
        const valuesPersonal = idsPersLimpios.map((persId) => [
          id_nueva_ocurrencia,
          persId,
        ]);
        await connection.query(
          "INSERT INTO personal_ocurrencia (id_ocurrencia, id_persona) VALUES ?",
          [valuesPersonal],
        );
        console.log(`👮 ${idsPersLimpios.length} agentes de apoyo vinculados.`);
      }
    }

    // ==========================================
    // 4. INSERTAR VEHÍCULOS DEL DETALLE
    // ==========================================
    // ==========================================
    // 4. INSERTAR VEHÍCULOS DEL DETALLE + AUDITORÍA DE RELEVO
    // ==========================================
    // ==========================================
    // 4. INSERTAR VEHÍCULOS DEL DETALLE + CHECKLIST + AUDITORÍA DE RELEVO
    // ==========================================
    if (vehiculos_detalle && vehiculos_detalle.length > 0) {
      for (const v of vehiculos_detalle) {
        const id_unidad = v.id_unidad;
        const odometro_inicial = v.odometro_inicial
          ? parseInt(v.odometro_inicial)
          : 0;
        const id_tipo_vehiculo = v.id_tipo_vehiculo || 2; // Por defecto 2 (Camioneta)

        // ─── A. CALCULAR EL TURNO EN TIEMPO REAL (REEMPLAZO DEL TRIGGER) ───
        const ahora = new Date();
        const hora_actual = ahora.toTimeString().split(" ")[0]; // Formato "HH:MM:SS"
        let turno_calculado = "NOCHE";

        if (id_tipo_vehiculo === 1) {
          // MOTOCICLETA
          if (hora_actual >= "05:30:00" && hora_actual < "13:30:00")
            turno_calculado = "MAÑANA";
          else if (hora_actual >= "13:30:00" && hora_actual < "20:30:00")
            turno_calculado = "TARDE";
        } else {
          // CAMIONETA O SCOOTER
          if (hora_actual >= "06:30:00" && hora_actual < "14:30:00")
            turno_calculado = "MAÑANA";
          else if (hora_actual >= "14:30:00" && hora_actual < "21:30:00")
            turno_calculado = "TARDE";
        }

        // ─── B. BUSCAR REGISTRO ANTERIOR ABIERTO (REEMPLAZO DEL TRIGGER) ───
        const sqlBuscarAnt = `
                    SELECT id_detalle, odometro_inicial, fecha_asignacion 
                    FROM ocurrencia_vehiculo_detalle
                    WHERE id_unidad = ? AND odometro_final IS NULL
                    ORDER BY fecha_asignacion DESC LIMIT 1`;

        const [registrosAnt] = await connection.query(sqlBuscarAnt, [
          id_unidad,
        ]);

        if (registrosAnt.length > 0) {
          const ant = registrosAnt[0];
          const fecha_ant = new Date(ant.fecha_asignacion);
          const horas_transcurridas = Math.abs(ahora - fecha_ant) / 36e5; // Diferencia en horas flotantes

          // Si está dentro del rango normal de relevo continuo (<= 10 horas)
          if (horas_transcurridas <= 10) {
            if (odometro_inicial >= ant.odometro_inicial) {
              // Kilometraje coherente -> Se cierra el servicio anterior limpio
              await connection.query(
                `UPDATE ocurrencia_vehiculo_detalle SET odometro_final = ?, estado_cierre = 'REGISTRADO' WHERE id_detalle = ?`,
                [odometro_inicial, ant.id_detalle],
              );
            } else {
              // Alerta kilometraje menor -> Pasa a revisión de auditoría
              await connection.query(
                `UPDATE ocurrencia_vehiculo_detalle SET estado_cierre = 'PENDIENTE_AUDITORIA' WHERE id_detalle = ?`,
                [ant.id_detalle],
              );
            }
          } else {
            // Pasaron más de 10 horas -> Se le olvidó cerrar turno
            await connection.query(
              `UPDATE ocurrencia_vehiculo_detalle SET estado_cierre = 'PENDIENTE_AUDITORIA' WHERE id_detalle = ?`,
              [ant.id_detalle],
            );
          }
        }

        // ─── C. INSERTAR EL NUEVO REGISTRO DE ASIGNACIÓN VEHÍCULAR ───
        const [resVehiculoDetalle] = await connection.query(
          `INSERT INTO ocurrencia_vehiculo_detalle 
                    (id_ocurrencia, id_tipo_vehiculo, id_unidad, tipo_asignacion, id_pnp, odometro_inicial, fecha_asignacion) 
                    VALUES (?, ?, ?, ?, ?, ?, NOW())`,
          [
            id_nueva_ocurrencia,
            id_tipo_vehiculo,
            id_unidad,
            turno_calculado,
            v.id_pnp || null,
            odometro_inicial,
          ],
        );

        // Capturamos el id_detalle que generó la base de datos para este vehículo específico
        const id_nuevo_detalle = resVehiculoDetalle.insertId;

        // D. INSERTAR CHECKLIST (Si existe en el payload, se inserta aquí)
        if (
          v.checklist_items &&
          Array.isArray(v.checklist_items) &&
          v.checklist_items.length > 0
        ) {
          const valuesChecklist = v.checklist_items.map((item) => [
            id_nuevo_detalle,
            parseInt(item.id_item),
            parseInt(item.esta_conforme),
            item.observacion || "",
          ]);
          await connection.query(
            "INSERT INTO ocurrencia_vehiculo_checklist (id_detalle, id_item, esta_conforme, observacion) VALUES ?",
            [valuesChecklist],
          );
        }
      }
      console.log(
        `🚗 ${vehiculos_detalle.length} vehículos y sus checklists procesados correctamente.`,
      );
    }

    // ==========================================
    // 5. PROCESAR SUBIDA DE FOTOS A CLOUDINARY
    // ==========================================
    if (fotos && Array.isArray(fotos) && fotos.length > 0) {
      const uploadPromises = fotos
        .filter((f) => f && f.base64_data)
        .map((f) => {
          const fileStr = f.base64_data.startsWith("data:")
            ? f.base64_data
            : `data:image/jpeg;base64,${f.base64_data}`;

          return cloudinary.uploader
            .upload(fileStr, {
              upload_preset: "renderizado",
              chunk_size: 6000000, // Bloques de 6MB para archivos pesados
            })
            .catch((err) => {
              console.error(
                "❌ Error subiendo una foto individual a Cloudinary:",
                err.message,
              );
              return null;
            });
        });

      const uploadResultsRaw = await Promise.all(uploadPromises);
      const uploadResults = uploadResultsRaw.filter((r) => r !== null);

      if (uploadResults.length > 0) {
        uploadedPublicIds = uploadResults.map((r) => r.public_id);

        const photoValues = uploadResults.map((r) => [
          id_nueva_ocurrencia,
          r.secure_url,
          r.public_id,
        ]);

        await connection.query(
          "INSERT INTO foto_ocurrencia_registro (id_ocurrencia, url_imagen, public_id) VALUES ?",
          [photoValues],
        );
        console.log(
          `📸 ${uploadResults.length} fotos subidas y registradas con éxito.`,
        );
      }
    }

    // ==========================================
    // 6. INSERTAR DETALLE DE LLAMADA
    // ==========================================
    if (detalle_llamada && detalle_llamada.numero_telefono) {
      await connection.query(
        "INSERT INTO detalle_llamada_ocurrencia (id_ocurrencia, numero_telefono, nombre_informante) VALUES (?, ?, ?)",
        [
          id_nueva_ocurrencia,
          detalle_llamada.numero_telefono,
          detalle_llamada.nombre_informante || "Anónimo",
        ],
      );
      console.log(`📞 Detalle de llamada registrado.`);
    }

    // ==========================================
    // 7. INSERTAR DETALLE DE AGRESORES
    // ==========================================
    if (
      agresores_detalle &&
      Array.isArray(agresores_detalle) &&
      agresores_detalle.length > 0
    ) {
      const valuesAgresores = agresores_detalle.map((a) => [
        id_nueva_ocurrencia,
        a.nombre_agresor || "N.N.",
        a.id_tipo_vehiculo || null,
        a.placa_agresor || null,
      ]);
      await connection.query(
        "INSERT INTO detalle_agresores_ocurrencia (id_ocurrencia, nombre_agresor, id_tipo_vehiculo, placa_agresor) VALUES ?",
        [valuesAgresores],
      );
      console.log(`⚠️ ${agresores_detalle.length} agresores registrados.`);
    }

    // ==========================================
    // 8. INSERTAR DETALLE DE VÍCTIMAS
    // ==========================================
    if (
      victimas_detalle &&
      Array.isArray(victimas_detalle) &&
      victimas_detalle.length > 0
    ) {
      const valuesVictimas = victimas_detalle.map((v) => [
        id_nueva_ocurrencia,
        v.nombre_victima || "N.N.",
        v.id_tipo_vehiculo || null,
        v.placa_victima || null,
        v.id_relacion_v || null,
      ]);
      await connection.query(
        "INSERT INTO detalle_victimas_ocurrencia (id_ocurrencia, nombre_victima, id_tipo_vehiculo, placa_victima, id_relacion_v) VALUES ?",
        [valuesVictimas],
      );
      console.log(`👤 ${victimas_detalle.length} víctimas registradas.`);
    }

    // Finaliza la transacción de forma exitosa
    await connection.commit();
    res.status(201).json({
      success: true,
      message:
        "Servicio iniciado y datos de ocurrencia consolidados correctamente.",
      id: id_nueva_ocurrencia,
    });
  } catch (error) {
    // Si hay error, revertimos la base de datos
    if (connection) await connection.rollback();
    console.error("🔴 ERROR EN INICIAR SERVICIO-CHECKLIST:", error.message);

    // Limpieza preventiva de imágenes en Cloudinary si falló la DB
    if (uploadedPublicIds.length > 0) {
      console.log(
        "🧹 Limpiando imágenes subidas a Cloudinary por error en transacción...",
      );
      for (const pId of uploadedPublicIds) {
        await cloudinary.uploader
          .destroy(pId)
          .catch((oerr) =>
            console.error("Error borrando huérfana:", oerr.message),
          );
      }
    }

    res.status(400).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});



//inseta bien ey mal del cheklist
app.post(
  "/api/vehiculo/iniciar-servicio-checkcompleto123seg",
  async (req, res) => {
    let connection;

    try {
      console.log(
        "📩 PETICIÓN RECIBIDA (Checklist + Ocurrencia + R2):",
        req.body
      );

      const {
        // Datos del Step 1 / Ocurrencia Principal
        id_usuario,
        id_lugar,
        id_modalidad,
        id_origen,
        id_camara,
        id_radio,
        id_zona,
        id_tipop,
        id_modalidadp,
        descripcion,
        hora_alerta,
        hora_llegada,
        hora_repliegue,
        latitud_gps,
        longitud_gps,
        nombre_punto_gps,
        referencia,
        unidad_encargada,
        fecha_evento,
        grupo,
        turno,
        estadoOcurrencia,
        fotos,
        vehiculos_detalle,
        id_personal_ids, // Array de IDs de personal de apoyo
        detalle_llamada, // Objeto: { numero_telefono, nombre_informante }
        agresores_detalle, // Array de objetos de agresores
        victimas_detalle, // Array de objetos de víctimas
      } = req.body;

      connection = await db.getConnection();
      await connection.beginTransaction();

      // ==========================================
      // 1. INSERTAR OCURRENCIA PRINCIPAL
      // ==========================================
      const sqlOcurrencia = `INSERT INTO ocurrencia_registro (
            descripcion, hora_alerta, hora_llegada, hora_repliegue, 
            id_lugar, id_usuario, id_modalidad, id_origen,
            id_tipop, id_modalidadp, latitud_gps, longitud_gps, 
            nombre_punto_gps, referencia, unidad_encargada, 
            fecha_reporte, fecha_evento, estado, grupo,turno
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW(), ?, ?, ?,?)`;

      const [resOcurrencia] = await connection.query(sqlOcurrencia, [
        descripcion,
        hora_alerta || null,
        hora_llegada || null,
        hora_repliegue || null,
        id_lugar,
        id_usuario,
        id_modalidad,
        id_origen,
        id_tipop || null,
        id_modalidadp || null,
        latitud_gps || 0,
        longitud_gps || 0,
        nombre_punto_gps || "",
        referencia || "",
     unidad_encargada || null,
        fecha_evento,
        estadoOcurrencia,
        grupo,
        turno,
      ]);

      const id_nueva_ocurrencia = resOcurrencia.insertId;
      console.log(`✨ Ocurrencia registrada con ID: ${id_nueva_ocurrencia}`);

      // ==========================================
      // 2. INSERTAR DETALLE DE CÁMARAS
      // ==========================================
      if (id_camara) {
        let idsCam = Array.isArray(id_camara)
          ? id_camara
          : typeof id_camara === "string"
            ? id_camara.split(",")
            : [];
        const idsCamLimpios = idsCam
          .map((id) => parseInt(id))
          .filter((id) => !isNaN(id));

        if (idsCamLimpios.length > 0) {
          const valuesCamara = idsCamLimpios.map((camId) => [
            id_nueva_ocurrencia,
            camId,
          ]);
          await connection.query(
            "INSERT INTO detalle_camara_ocurrencia (id_ocurrencia, id_camara) VALUES ?",
            [valuesCamara]
          );
          console.log(`🎥 ${idsCamLimpios.length} cámaras vinculadas.`);
        }
      }

      // ==========================================
      // 3. INSERTAR PERSONAL DE APOYO
      // ==========================================
      if (id_personal_ids) {
        let idsPers = Array.isArray(id_personal_ids)
          ? id_personal_ids
          : typeof id_personal_ids === "string"
            ? id_personal_ids.split(",")
            : [];
        const idsPersLimpios = idsPers
          .map((id) => parseInt(id))
          .filter((id) => !isNaN(id));

        if (idsPersLimpios.length > 0) {
          const valuesPersonal = idsPersLimpios.map((persId) => [
            id_nueva_ocurrencia,
            persId,
          ]);
          await connection.query(
            "INSERT INTO personal_ocurrencia (id_ocurrencia, id_persona) VALUES ?",
            [valuesPersonal]
          );
          console.log(
            `👮 ${idsPersLimpios.length} agentes de apoyo vinculados.`
          );
        }
      }

      // ==========================================
      // 4. INSERTAR VEHÍCULOS DEL DETALLE Y CHECKLIST
      // ==========================================
      if (vehiculos_detalle && Array.isArray(vehiculos_detalle) && vehiculos_detalle.length > 0) {
        for (const v of vehiculos_detalle) {
          const id_unidad = v.id_unidad;
          const odometro_inicial = v.odometro_inicial ? parseInt(v.odometro_inicial) : 0;
          const id_tipo_vehiculo = v.id_tipo_vehiculo || 2;

          let turno_a_guardar = null;
          let id_radio_final = null;
          let id_zona_final = null;

          // Normalización numérica para evitar discrepancias tipo string/number
          const modalidadNum = Number(id_modalidad);

          // SOLO EJECUTAR LÓGICA DE VEHÍCULOS SI ID_MODALIDAD ES 1
          if (modalidadNum === 1) {
            id_radio_final = v.id_radio || id_radio || null;
            id_zona_final = v.id_zona || id_zona || null;

            const horaNum = new Date().getHours();

            // 1. LÓGICA DE ESTADO (ACTIVO/INACTIVO)
            let es_activo = false;
            if (id_tipo_vehiculo === 1) {
              // MOTO
              if (
                (horaNum >= 5 && horaNum < 14) ||
                (horaNum >= 13 && horaNum < 21) ||
                horaNum >= 20 ||
                horaNum < 6
              )
                es_activo = true;
            } else {
              // OTROS
              if (
                (horaNum >= 6 && horaNum < 15) ||
                (horaNum >= 14 && horaNum < 22) ||
                horaNum >= 21 ||
                horaNum < 7
              )
                es_activo = true;
            }
            turno_a_guardar = es_activo ? "ACTIVO" : "INACTIVO";

            // 2. AUDITORÍA DE RELEVO (BUSCAR REGISTRO ANTERIOR ABIERTO)
            const sqlBuscarAnt = `
                SELECT id_detalle, odometro_inicial, fecha_asignacion 
                FROM ocurrencia_vehiculo_detalle
                WHERE id_unidad = ? AND odometro_final IS NULL
                ORDER BY fecha_asignacion DESC LIMIT 1`;

            const [registrosAnt] = await connection.query(sqlBuscarAnt, [id_unidad]);

            if (registrosAnt.length > 0) {
              const ant = registrosAnt[0];
              const fecha_ant = new Date(ant.fecha_asignacion);
              const horas_transcurridas = Math.abs(new Date() - fecha_ant) / 36e5;

              if (
                horas_transcurridas <= 10 &&
                odometro_inicial >= ant.odometro_inicial
              ) {
                await connection.query(
                  `UPDATE ocurrencia_vehiculo_detalle SET odometro_final = ?, estado_cierre = 'REGISTRADO' WHERE id_detalle = ?`,
                  [odometro_inicial, ant.id_detalle]
                );
              } else {
                await connection.query(
                  `UPDATE ocurrencia_vehiculo_detalle SET estado_cierre = 'PENDIENTE_AUDITORIA' WHERE id_detalle = ?`,
                  [ant.id_detalle]
                );
              }
            }
          }

          // 3. INSERTAR NUEVO REGISTRO EN VEHICULO_DETALLE
          const [resVehiculoDetalle] = await connection.query(
            `INSERT INTO ocurrencia_vehiculo_detalle 
            (id_ocurrencia, id_tipo_vehiculo, id_unidad, tipo_asignacion, id_pnp, odometro_inicial, fecha_asignacion, id_radio, id_zona) 
            VALUES (?, ?, ?, ?, ?, ?, NOW(), ?, ?)`,
            [
              id_nueva_ocurrencia,
              id_tipo_vehiculo,
              id_unidad,
              turno_a_guardar,
              v.id_pnp || null,
              odometro_inicial,
              id_radio_final,
              id_zona_final,
            ]
          );

          const id_detalle_insertado = resVehiculoDetalle.insertId;
          console.log(`🚛 Vehículo registrado en detalle con ID: ${id_detalle_insertado}`);

          // 4. INSERTAR CHECKLIST (Procesa checklist_items o checklist)
          const itemsChecklist = v.checklist_items || v.checklist;

          if (Array.isArray(itemsChecklist) && itemsChecklist.length > 0) {
            const valuesChecklist = itemsChecklist
              .map((item) => {
                const idItem = parseInt(item.id_item || item.id);
                // Evalúa formatos booleano, numérico o string
                const estaConforme =
                  item.esta_conforme === true ||
                  item.esta_conforme === 1 ||
                  item.esta_conforme === "1"
                    ? 1
                    : 0;
                const observacion = item.observacion || "";

                if (isNaN(idItem)) return null;

                return [
                  id_detalle_insertado,
                  idItem,
                  estaConforme,
                  observacion,
                ];
              })
              .filter((row) => row !== null); // Limpieza de registros inválidos

            if (valuesChecklist.length > 0) {
              await connection.query(
                "INSERT INTO ocurrencia_vehiculo_checklist (id_detalle, id_item, esta_conforme, observacion) VALUES ?",
                [valuesChecklist]
              );
              console.log(
                `📋 ${valuesChecklist.length} ítems de checklist insertados para el detalle ${id_detalle_insertado}.`
              );
            } else {
              console.warn(
                "⚠️ El arreglo de checklist no contenía IDs de ítems válidos."
              );
            }
          } else {
            console.warn(
              `⚠️ No se encontraron ítems de checklist para la unidad ${id_unidad}.`
            );
          }
        }
      }

      // ==========================================
      // 5. INSERTAR DETALLE DE LLAMADA
      // ==========================================
      if (detalle_llamada && detalle_llamada.numero_telefono) {
        await connection.query(
          "INSERT INTO detalle_llamada_ocurrencia (id_ocurrencia, numero_telefono, nombre_informante) VALUES (?, ?, ?)",
          [
            id_nueva_ocurrencia,
            detalle_llamada.numero_telefono,
            detalle_llamada.nombre_informante || "Anónimo",
          ]
        );
      }

      // ==========================================
      // 6. INSERTAR DETALLE DE AGRESORES
      // ==========================================
      if (
        agresores_detalle &&
        Array.isArray(agresores_detalle) &&
        agresores_detalle.length > 0
      ) {
        const valuesAgresores = agresores_detalle.map((a) => [
          id_nueva_ocurrencia,
          a.nombre_agresor || "N.N.",
          a.id_tipo_vehiculo || null,
          a.placa_agresor || null,
        ]);
        await connection.query(
          "INSERT INTO detalle_agresores_ocurrencia (id_ocurrencia, nombre_agresor, id_tipo_vehiculo, placa_agresor) VALUES ?",
          [valuesAgresores]
        );
      }

      // ==========================================
      // 7. INSERTAR DETALLE DE VÍCTIMAS
      // ==========================================
      if (
        victimas_detalle &&
        Array.isArray(victimas_detalle) &&
        victimas_detalle.length > 0
      ) {
        const valuesVictimas = victimas_detalle.map((v) => [
          id_nueva_ocurrencia,
          v.nombre_victima || "N.N.",
          v.id_tipo_vehiculo || null,
          v.placa_victima || null,
          v.id_relacion_v || null,
        ]);
        await connection.query(
          "INSERT INTO detalle_victimas_ocurrencia (id_ocurrencia, nombre_victima, id_tipo_vehiculo, placa_victima, id_relacion_v) VALUES ?",
          [valuesVictimas]
        );
      }

      // Confirmar todos los cambios en la base de datos
      await connection.commit();

      // RESPUESTA AL CLIENTE
      res.status(201).json({
        success: true,
        message: "Servicio e inicio de checklist guardados correctamente.",
        id: id_nueva_ocurrencia,
      });

      // =========================================================
      // 8. PROCESAR Y SUBIR FOTOS A CLOUDFLARE R2 EN SEGUNDO PLANO
      // =========================================================
      if (fotos && Array.isArray(fotos) && fotos.length > 0) {
        procesarYSubirFotosSegundoPlano(id_nueva_ocurrencia, fotos, db).catch(
          (err) => {
            console.error(
              "🔴 Error en subida asíncrona de fotos a R2:",
              err.message
            );
          }
        );
      }
    } catch (error) {
      if (connection) await connection.rollback();
      console.error("🔴 ERROR EN REGISTRO DE INICIO DE SERVICIO:", error.message);
      if (!res.headersSent) {
        res.status(400).json({ success: false, error: error.message });
      }
    } finally {
      if (connection) connection.release();
    }
  }
);
//solo inserta lo que esa mal
app.post("/api/vehiculo/iniciar-servicio-checkcompleto123ss",
  async (req, res) => {
    let connection;

    try {
      console.log(
        "📩 PETICIÓN RECIBIDA (Checklist + Ocurrencia + R2):",
        req.body
      );

      const {
        // Datos del Step 1 / Ocurrencia Principal
        id_usuario,
        id_lugar,
        id_modalidad,
        id_origen,
        id_camara,
        id_radio,
        id_zona,
        id_tipop,
        id_modalidadp,
        descripcion,
        hora_alerta,
        hora_llegada,
        hora_repliegue,
        latitud_gps,
        longitud_gps,
        nombre_punto_gps,
        referencia,
        unidad_encargada,
        fecha_evento,
        grupo,
        turno,
        estadoOcurrencia,
        fotos,
        vehiculos_detalle,
        id_personal_ids, // Array de IDs de personal de apoyo
        detalle_llamada, // Objeto: { numero_telefono, nombre_informante }
        agresores_detalle, // Array de objetos de agresores
        victimas_detalle, // Array de objetos de víctimas
      } = req.body;

      connection = await db.getConnection();
      await connection.beginTransaction();

      // ==========================================
      // 1. INSERTAR OCURRENCIA PRINCIPAL
      // ==========================================
      const sqlOcurrencia = `INSERT INTO ocurrencia_registro (
            descripcion, hora_alerta, hora_llegada, hora_repliegue, 
            id_lugar, id_usuario, id_modalidad, id_origen,
            id_tipop, id_modalidadp, latitud_gps, longitud_gps, 
            nombre_punto_gps, referencia, unidad_encargada, 
            fecha_reporte, fecha_evento, estado, grupo,turno
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW(), ?, ?, ?,?)`;

      const [resOcurrencia] = await connection.query(sqlOcurrencia, [
        descripcion,
        hora_alerta || null,
        hora_llegada || null,
        hora_repliegue || null,
        id_lugar,
        id_usuario,
        id_modalidad,
        id_origen,
        id_tipop || null,
        id_modalidadp || null,
        latitud_gps || 0,
        longitud_gps || 0,
        nombre_punto_gps || "",
        referencia || "",
     unidad_encargada || null,
        fecha_evento,
        estadoOcurrencia,
        grupo,
        turno || null,
      ]);

      const id_nueva_ocurrencia = resOcurrencia.insertId;
      console.log(`✨ Ocurrencia registrada con ID: ${id_nueva_ocurrencia}`);

      // ==========================================
      // 2. INSERTAR DETALLE DE CÁMARAS
      // ==========================================
      if (id_camara) {
        let idsCam = Array.isArray(id_camara)
          ? id_camara
          : typeof id_camara === "string"
            ? id_camara.split(",")
            : [];
        const idsCamLimpios = idsCam
          .map((id) => parseInt(id))
          .filter((id) => !isNaN(id));

        if (idsCamLimpios.length > 0) {
          const valuesCamara = idsCamLimpios.map((camId) => [
            id_nueva_ocurrencia,
            camId,
          ]);
          await connection.query(
            "INSERT INTO detalle_camara_ocurrencia (id_ocurrencia, id_camara) VALUES ?",
            [valuesCamara]
          );
          console.log(`🎥 ${idsCamLimpios.length} cámaras vinculadas.`);
        }
      }

      // ==========================================
      // 3. INSERTAR PERSONAL DE APOYO
      // ==========================================
      if (id_personal_ids) {
        let idsPers = Array.isArray(id_personal_ids)
          ? id_personal_ids
          : typeof id_personal_ids === "string"
            ? id_personal_ids.split(",")
            : [];
        const idsPersLimpios = idsPers
          .map((id) => parseInt(id))
          .filter((id) => !isNaN(id));

        if (idsPersLimpios.length > 0) {
          const valuesPersonal = idsPersLimpios.map((persId) => [
            id_nueva_ocurrencia,
            persId,
          ]);
          await connection.query(
            "INSERT INTO personal_ocurrencia (id_ocurrencia, id_persona) VALUES ?",
            [valuesPersonal]
          );
          console.log(
            `👮 ${idsPersLimpios.length} agentes de apoyo vinculados.`
          );
        }
      }

      // ==========================================
      // 4. INSERTAR VEHÍCULOS DEL DETALLE Y CHECKLIST
      // ==========================================
      if (vehiculos_detalle && Array.isArray(vehiculos_detalle) && vehiculos_detalle.length > 0) {
        for (const v of vehiculos_detalle) {
          const id_unidad = v.id_unidad;
          const odometro_inicial = v.odometro_inicial ? parseInt(v.odometro_inicial) : 0;
          const id_tipo_vehiculo = v.id_tipo_vehiculo || 2;

          let turno_a_guardar = null;
          let id_radio_final = null;
          let id_zona_final = null;

          const modalidadNum = Number(id_modalidad);

          if (modalidadNum === 1) {
            id_radio_final = v.id_radio || id_radio || null;
            id_zona_final = v.id_zona || id_zona || null;

            const horaNum = new Date().getHours();

            let es_activo = false;
            if (id_tipo_vehiculo === 1) {
              if (
                (horaNum >= 5 && horaNum < 14) ||
                (horaNum >= 13 && horaNum < 21) ||
                horaNum >= 20 ||
                horaNum < 6
              )
                es_activo = true;
            } else {
              if (
                (horaNum >= 6 && horaNum < 15) ||
                (horaNum >= 14 && horaNum < 22) ||
                horaNum >= 21 ||
                horaNum < 7
              )
                es_activo = true;
            }
            turno_a_guardar = es_activo ? "ACTIVO" : "INACTIVO";

            const sqlBuscarAnt = `
                SELECT id_detalle, odometro_inicial, fecha_asignacion 
                FROM ocurrencia_vehiculo_detalle
                WHERE id_unidad = ? AND odometro_final IS NULL
                ORDER BY fecha_asignacion DESC LIMIT 1`;

            const [registrosAnt] = await connection.query(sqlBuscarAnt, [id_unidad]);

            if (registrosAnt.length > 0) {
              const ant = registrosAnt[0];
              const fecha_ant = new Date(ant.fecha_asignacion);
              const horas_transcurridas = Math.abs(new Date() - fecha_ant) / 36e5;

              if (
                horas_transcurridas <= 10 &&
                odometro_inicial >= ant.odometro_inicial
              ) {
                await connection.query(
                  `UPDATE ocurrencia_vehiculo_detalle SET odometro_final = ?, estado_cierre = 'REGISTRADO' WHERE id_detalle = ?`,
                  [odometro_inicial, ant.id_detalle]
                );
              } else {
                await connection.query(
                  `UPDATE ocurrencia_vehiculo_detalle SET estado_cierre = 'PENDIENTE_AUDITORIA' WHERE id_detalle = ?`,
                  [ant.id_detalle]
                );
              }
            }
          }

          const [resVehiculoDetalle] = await connection.query(
            `INSERT INTO ocurrencia_vehiculo_detalle 
            (id_ocurrencia, id_tipo_vehiculo, id_unidad, tipo_asignacion, id_pnp, odometro_inicial, fecha_asignacion, id_radio, id_zona) 
            VALUES (?, ?, ?, ?, ?, ?, NOW(), ?, ?)`,
            [
              id_nueva_ocurrencia,
              id_tipo_vehiculo,
              id_unidad,
              turno_a_guardar,
              v.id_pnp || null,
              odometro_inicial,
              id_radio_final,
              id_zona_final,
            ]
          );

          const id_detalle_insertado = resVehiculoDetalle.insertId;
          console.log(`🚛 Vehículo registrado en detalle con ID: ${id_detalle_insertado}`);

          // -------------------------------------------------------------
          // 4.1. FILTRAR Y GUARDAR SOLO LO QUE ESTÁ MAL (esta_conforme === 0)
          // -------------------------------------------------------------
          const itemsChecklist = v.checklist_items || v.checklist;

          if (Array.isArray(itemsChecklist) && itemsChecklist.length > 0) {
            const valuesChecklist = itemsChecklist
              .filter((item) => {
                // Evaluamos si NO está conforme (esta_conforme === 0, false, "0")
                const estaConforme =
                  item.esta_conforme === true ||
                  item.esta_conforme === 1 ||
                  item.esta_conforme === "1";

                return !estaConforme; // Conserva SOLO los defectuosos/observados
              })
              .map((item) => {
                const idItem = parseInt(item.id_item || item.id);
                const observacion = item.observacion || "";

                if (isNaN(idItem)) return null;

                return [
                  id_detalle_insertado,
                  idItem,
                  0, // Guardamos 0 explicitamente
                  observacion,
                ];
              })
              .filter((row) => row !== null);

            if (valuesChecklist.length > 0) {
              await connection.query(
                "INSERT INTO ocurrencia_vehiculo_checklist (id_detalle, id_item, esta_conforme, observacion) VALUES ?",
                [valuesChecklist]
              );
              console.log(
                `⚠️ ${valuesChecklist.length} observaciones registradas para el vehículo ${id_unidad}.`
              );
            } else {
              console.log(
                `✅ El vehículo ${id_unidad} pasó la inspección sin observaciones (sin novedades).`
              );
            }
          }
        }
      }

      // ==========================================
      // 5. INSERTAR DETALLE DE LLAMADA
      // ==========================================
      if (detalle_llamada && detalle_llamada.numero_telefono) {
        await connection.query(
          "INSERT INTO detalle_llamada_ocurrencia (id_ocurrencia, numero_telefono, nombre_informante) VALUES (?, ?, ?)",
          [
            id_nueva_ocurrencia,
            detalle_llamada.numero_telefono,
            detalle_llamada.nombre_informante || "Anónimo",
          ]
        );
      }

      // ==========================================
      // 6. INSERTAR DETALLE DE AGRESORES
      // ==========================================
      if (
        agresores_detalle &&
        Array.isArray(agresores_detalle) &&
        agresores_detalle.length > 0
      ) {
        const valuesAgresores = agresores_detalle.map((a) => [
          id_nueva_ocurrencia,
          a.nombre_agresor || "N.N.",
          a.id_tipo_vehiculo || null,
          a.placa_agresor || null,
        ]);
        await connection.query(
          "INSERT INTO detalle_agresores_ocurrencia (id_ocurrencia, nombre_agresor, id_tipo_vehiculo, placa_agresor) VALUES ?",
          [valuesAgresores]
        );
      }

      // ==========================================
      // 7. INSERTAR DETALLE DE VÍCTIMAS
      // ==========================================
      if (
        victimas_detalle &&
        Array.isArray(victimas_detalle) &&
        victimas_detalle.length > 0
      ) {
        const valuesVictimas = victimas_detalle.map((v) => [
          id_nueva_ocurrencia,
          v.nombre_victima || "N.N.",
          v.id_tipo_vehiculo || null,
          v.placa_victima || null,
          v.id_relacion_v || null,
        ]);
        await connection.query(
          "INSERT INTO detalle_victimas_ocurrencia (id_ocurrencia, nombre_victima, id_tipo_vehiculo, placa_victima, id_relacion_v) VALUES ?",
          [valuesVictimas]
        );
      }

      await connection.commit();

      res.status(201).json({
        success: true,
        message: "Servicio e inicio de checklist guardados correctamente.",
        id: id_nueva_ocurrencia,
      });

      // =========================================================
      // 8. PROCESAR Y SUBIR FOTOS A CLOUDFLARE R2 EN SEGUNDO PLANO
      // =========================================================
      if (fotos && Array.isArray(fotos) && fotos.length > 0) {
        procesarYSubirFotosSegundoPlano(id_nueva_ocurrencia, fotos, db).catch(
          (err) => {
            console.error(
              "🔴 Error en subida asíncrona de fotos a R2:",
              err.message
            );
          }
        );
      }
    } catch (error) {
      if (connection) await connection.rollback();
      console.error("🔴 ERROR EN REGISTRO DE INICIO DE SERVICIO:", error.message);
      if (!res.headersSent) {
        res.status(400).json({ success: false, error: error.message });
      }
    } finally {
      if (connection) connection.release();
    }
  }
);

// ==========================================
// FUNCIÓN: CALCULAR FECHA OPERATIVA
// ==========================================
function calcularFechaOperativa(fechaEventoStr, horaStr, tipoAccion, idTipoVehiculo, turnoSeleccionado) {
  const [hora, minuto] = String(horaStr || "00:00").split(":").map(Number);
  const hHora = hora + (minuto || 0) / 60;
  
  const [anio, mes, dia] = String(fechaEventoStr).split(" ")[0].split("-").map(Number);
  let fechaObj = new Date(anio, mes - 1, dia);
  
  // Regla 1: Mañana y Tarde nunca cambian de día (toleran adelantos o retrasos)
  if (turnoSeleccionado === "MAÑANA" || turnoSeleccionado === "TARDE") {
    return `${anio}-${String(mes).padStart(2, '0')}-${String(dia).padStart(2, '0')}`;
  }

  // Regla 2: Turno Noche (cruza la medianoche)
  const esMotocicleta = Number(idTipoVehiculo) === 2;
  const limiteFin = esMotocicleta ? 10 : 11; // 10 AM para motos, 11 AM para autos
  
  const retrocederDia = (tipoAccion === 'FIN' && hHora < limiteFin);
  
  if (retrocederDia) {
    fechaObj.setDate(fechaObj.getDate() - 1);
  }
  
  const y = fechaObj.getFullYear();
  const m = String(fechaObj.getMonth() + 1).padStart(2, '0');
  const d = String(fechaObj.getDate()).padStart(2, '0');
  
  return `${y}-${m}-${d}`;
}


// ==========================================
// 1. ENDPOINT: INICIO DE SERVICIO
// ==========================================
// ==========================================
// FUNCIÓN: CALCULAR FECHA OPERATIVA
// ==========================================
function calcularFechaOperativa(fechaEventoStr, horaStr, tipoAccion, idTipoVehiculo, turnoSeleccionado) {
  const [hora, minuto] = String(horaStr || "00:00").split(":").map(Number);
  const hHora = hora + (minuto || 0) / 60;
  
  const [anio, mes, dia] = String(fechaEventoStr).split(" ")[0].split("-").map(Number);
  let fechaObj = new Date(anio, mes - 1, dia);
  
  // Regla 1: Mañana y Tarde nunca cambian de día (toleran adelantos o retrasos)
  if (turnoSeleccionado === "MAÑANA" || turnoSeleccionado === "TARDE") {
    return `${anio}-${String(mes).padStart(2, '0')}-${String(dia).padStart(2, '0')}`;
  }

  // Regla 2: Turno Noche (cruza la medianoche)
  const esMotocicleta = Number(idTipoVehiculo) === 2;
  const limiteFin = esMotocicleta ? 10 : 11; // 10 AM para motos, 11 AM para autos
  
  const retrocederDia = (tipoAccion === 'FIN' && hHora < limiteFin);
  
  if (retrocederDia) {
    fechaObj.setDate(fechaObj.getDate() - 1);
  }
  
  const y = fechaObj.getFullYear();
  const m = String(fechaObj.getMonth() + 1).padStart(2, '0');
  const d = String(fechaObj.getDate()).padStart(2, '0');
  
  return `${y}-${m}-${d}`;
}

// ==========================================
// 1. ENDPOINT: INICIO DE SERVICIO
// ==========================================
app.post("/api/vehiculo/iniciar-servicio", async (req, res) => {
  let connection;
  try {
    const {
      id_usuario, id_lugar, id_modalidad, id_origen, id_camara, id_radio, id_zona,
      id_tipop, id_modalidadp, descripcion, hora_alerta, hora_llegada, hora_repliegue,
      latitud_gps, longitud_gps, nombre_punto_gps, referencia, unidad_encargada,
      fecha_evento, grupo, turno, estadoOcurrencia, fotos, vehiculos_detalle,
      id_personal_ids, detalle_llamada, agresores_detalle, victimas_detalle,
      sector_asignado, // <--- 1. Recibimos el sector asignado del body
    } = req.body || {};

    if (!id_usuario || !id_lugar || !id_modalidad || !fecha_evento) {
      return res.status(400).json({ success: false, error: "Faltan campos obligatorios." });
    }

    connection = await db.getConnection();
    await connection.beginTransaction();

    const { fechaHora: fechaReportePeru } = obtenerFechaHoraPeru();
    
    const idRadioFinal =
      id_radio ||
      (Array.isArray(vehiculos_detalle)
        ? vehiculos_detalle.find((v) => v?.id_radio)?.id_radio
        : null) ||
      null;

    const idZonaFinal =
      id_zona ||
      (Array.isArray(vehiculos_detalle)
        ? vehiculos_detalle.find((v) => v?.id_zona)?.id_zona
        : null) ||
      null;

    // Validamos que el sector esté entre los valores permitidos, si no, se va como NULL
    const sectoresPermitidos = ["1", "2", "3", "RF","GENERAL"];
    const sectorFinal = sectoresPermitidos.includes(String(sector_asignado)) 
      ? String(sector_asignado) 
      : null;

    // 2. Agregamos sector_asignado a la consulta SQL de ocurrencia_registro
    const sqlOcurrencia = `INSERT INTO ocurrencia_registro (
      descripcion, hora_alerta, hora_llegada, hora_repliegue, 
      id_lugar, id_usuario, id_modalidad, id_modalidad_inicial, id_origen,
      id_tipop, id_modalidadp, latitud_gps, longitud_gps, 
      nombre_punto_gps, referencia, unidad_encargada, 
      fecha_reporte, fecha_evento, estado, grupo, turno, id_radio, id_zona, sector_asignado
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`;

    const [resOcurrencia] = await connection.query(sqlOcurrencia, [
      descripcion || "Inicio de Servicio",
      hora_alerta || null,
      hora_llegada || null,
      hora_repliegue || null,
      Number(id_lugar),
      Number(id_usuario),
      Number(id_modalidad),
      Number(id_modalidad),
      id_origen ? Number(id_origen) : 1,
      id_tipop || null,
      id_modalidadp || null,
      latitud_gps || 0,
      longitud_gps || 0,
      nombre_punto_gps || "",
      referencia || "",
   unidad_encargada || null,
      fechaReportePeru,
      fecha_evento,
      estadoOcurrencia || "PENDIENTE",
      grupo || null,
      turno || null,
      idRadioFinal ? Number(idRadioFinal) : null,
      idZonaFinal ? Number(idZonaFinal) : null,
      sectorFinal, // <--- 3. Pasamos el valor validado al array de parámetros
    ]);

    const id_nueva_ocurrencia = resOcurrencia.insertId;

    if (id_camara) {
      const idsCam = Array.isArray(id_camara) ? id_camara : String(id_camara).split(",");
      const idsCamLimpios = [...new Set(idsCam.map((id) => parseInt(id, 10)).filter((id) => !Number.isNaN(id)))];
      if (idsCamLimpios.length > 0) {
        await connection.query(
          "INSERT INTO detalle_camara_ocurrencia (id_ocurrencia, id_camara) VALUES ?",
          [idsCamLimpios.map((camId) => [id_nueva_ocurrencia, camId])]
        );
      }
    }

    if (id_personal_ids) {
      const idsPers = Array.isArray(id_personal_ids) ? id_personal_ids : String(id_personal_ids).split(",");
      const idsPersLimpios = [...new Set(idsPers.map((id) => parseInt(id, 10)).filter((id) => !Number.isNaN(id)))];
      if (idsPersLimpios.length > 0) {
        await connection.query(
          "INSERT INTO personal_ocurrencia (id_ocurrencia, id_persona) VALUES ?",
          [idsPersLimpios.map((persId) => [id_nueva_ocurrencia, persId])]
        );
      }
    }

    if (Array.isArray(vehiculos_detalle) && vehiculos_detalle.length > 0) {
      for (const v of vehiculos_detalle) {
        const id_unidad = v.id_unidad;
        const odometro_inicial = v.odometro_inicial ? parseInt(v.odometro_inicial, 10) : 0;
        const id_tipo_vehiculo = v.id_tipo_vehiculo || 2;

        const fechaOperativaAsignacion = calcularFechaOperativa(
          fecha_evento,
          hora_alerta || "00:00",
          "INICIO",
          id_tipo_vehiculo,
          turno
        );

        const [vehiculoAbiertoPrevio] = await connection.query(
          `SELECT ini.id_detalle
           FROM ocurrencia_vehiculo_detalle ini
           WHERE ini.id_unidad = ?
             AND ini.odometro_inicial IS NOT NULL
             AND ini.odometro_final IS NULL
             AND NOT EXISTS (
               SELECT 1
               FROM ocurrencia_vehiculo_detalle fin
               WHERE fin.id_unidad = ini.id_unidad
                 AND fin.odometro_final IS NOT NULL
                 AND fin.odometro_inicial IS NULL
                 AND (
                   fin.fecha_asignacion > ini.fecha_asignacion
                   OR (fin.fecha_asignacion = ini.fecha_asignacion AND fin.id_detalle > ini.id_detalle)
                 )
             )
           ORDER BY ini.fecha_asignacion DESC, ini.id_detalle DESC
           LIMIT 1`,
          [id_unidad]
        );

        if (vehiculoAbiertoPrevio.length > 0) {
          console.warn(`⚠️ Unidad ${id_unidad} con inicio huérfano (${vehiculoAbiertoPrevio[0].id_detalle}). Cerrando preventivamente.`);
          await connection.query(
            `UPDATE ocurrencia_vehiculo_detalle
             SET odometro_final = odometro_inicial, estado_cierre = 'AUDITORIA_SOLO_INICIO'
             WHERE id_detalle = ?`,
            [vehiculoAbiertoPrevio[0].id_detalle]
          );
        }

        let turno_a_guardar = null;
        if (Number(id_modalidad) === 1) {
          turno_a_guardar = "ACTIVO";
        }

        const [resVehiculoDetalle] = await connection.query(
          `INSERT INTO ocurrencia_vehiculo_detalle 
          (id_ocurrencia, id_tipo_vehiculo, id_unidad, tipo_asignacion, id_pnp, odometro_inicial, fecha_asignacion) 
          VALUES (?, ?, ?, ?, ?, ?, ?)`,
          [
            id_nueva_ocurrencia,
            id_tipo_vehiculo,
            id_unidad,
            turno_a_guardar,
            v.id_pnp || null,
            odometro_inicial,
            `${fechaOperativaAsignacion} ${hora_alerta || "00:00:00"}`,
          ]
        );

        const id_detalle_insertado = resVehiculoDetalle.insertId;

        const itemsChecklist = v.checklist_items || v.checklist;
        if (Array.isArray(itemsChecklist) && itemsChecklist.length > 0) {
          const valuesChecklist = itemsChecklist
            .filter(
              (item) =>
                !(
                  item.esta_conforme === true ||
                  item.esta_conforme === 1 ||
                  item.esta_conforme === "1"
                )
            )
            .map((item) => {
              const idItem = parseInt(item.id_item || item.id, 10);
              return Number.isNaN(idItem)
                ? null
                : [id_detalle_insertado, idItem, 0, item.observacion || ""];
            })
            .filter((row) => row !== null);

          if (valuesChecklist.length > 0) {
            await connection.query(
              "INSERT INTO ocurrencia_vehiculo_checklist (id_detalle, id_item, esta_conforme, observacion) VALUES ?",
              [valuesChecklist]
            );
          }
        }
      }
    }

    if (detalle_llamada && detalle_llamada.numero_telefono) {
      await connection.query(
        "INSERT INTO detalle_llamada_ocurrencia (id_ocurrencia, numero_telefono, nombre_informante) VALUES (?, ?, ?)",
        [
          id_nueva_ocurrencia,
          detalle_llamada.numero_telefono,
          detalle_llamada.nombre_informante || "Anónimo",
        ]
      );
    }

    if (Array.isArray(agresores_detalle) && agresores_detalle.length > 0) {
      const valuesAgresores = agresores_detalle.map((a) => [
        id_nueva_ocurrencia,
        a.nombre_agresor || "N.N.",
        a.id_tipo_vehiculo || null,
        a.placa_agresor || null,
      ]);
      await connection.query(
        "INSERT INTO detalle_agresores_ocurrencia (id_ocurrencia, nombre_agresor, id_tipo_vehiculo, placa_agresor) VALUES ?",
        [valuesAgresores]
      );
    }

    if (Array.isArray(victimas_detalle) && victimas_detalle.length > 0) {
      const valuesVictimas = victimas_detalle.map((v) => [
        id_nueva_ocurrencia,
        v.nombre_victima || "N.N.",
        v.id_tipo_vehiculo || null,
        v.placa_victima || null,
        v.id_relacion_v || null,
      ]);
      await connection.query(
        "INSERT INTO detalle_victimas_ocurrencia (id_ocurrencia, nombre_victima, id_tipo_vehiculo, placa_victima, id_relacion_v) VALUES ?",
        [valuesVictimas]
      );
    }

    const { fotosYaSubidas, fotosPendientesSubir } = clasificarFotosRegistro(id_nueva_ocurrencia, fotos);
    if (fotosYaSubidas.length > 0) {
      await connection.query(
        "INSERT INTO foto_ocurrencia_registro (id_ocurrencia, url_imagen, public_id) VALUES ?",
        [fotosYaSubidas]
      );
    }

  await connection.commit();
    ocurrenciasCacheVersion++;
    res.status(201).json({
      success: true,
      message: "Inicio de servicio guardado correctamente.",
      id: id_nueva_ocurrencia,
    });

    if (fotosPendientesSubir.length > 0) {
      procesarYSubirFotosSegundoPlano(
        id_nueva_ocurrencia,
        fotosPendientesSubir,
        db,
        id_modalidad,
        fecha_evento
      ).catch((err) => {
        console.error("🔴 Error en segundo plano de fotos (iniciar-servicio):", err.message);
      });
    }
  } catch (error) {
    if (connection) {
      try {
        await connection.rollback();
      } catch (rbErr) {
        console.error("🔴 Error en rollback:", rbErr.message);
      }
    }
    console.error("🔴 ERROR EN INICIO:", error.message);
    if (!res.headersSent) {
      res.status(500).json({ success: false, error: "Error al iniciar servicio." });
    }
  } finally {
    if (connection) connection.release();
  }
});

// ==========================================
// FIN DE SERVICIO VEHÍCULOS
// ==========================================
app.post("/api/vehiculo/finalizar-servicio", async (req, res) => {
  let connection;
  try {
    const {
      id_usuario, id_lugar, id_modalidad, id_origen, descripcion, hora_alerta,
      latitud_gps, longitud_gps, nombre_punto_gps, referencia, unidad_encargada,
      fecha_evento, grupo, turno, estadoOcurrencia, fotos, vehiculos_detalle,
    } = req.body || {};

    if (!id_usuario || !id_lugar || !id_modalidad || !fecha_evento) {
      return res.status(400).json({ success: false, error: "Faltan campos obligatorios." });
    }

    connection = await db.getConnection();
    await connection.beginTransaction();

    const { fechaHora: fechaReportePeru } = obtenerFechaHoraPeru();

    const sqlOcurrencia = `INSERT INTO ocurrencia_registro (
      descripcion, hora_alerta, hora_llegada, hora_repliegue, 
      id_lugar, id_usuario, id_modalidad, id_modalidad_inicial, id_origen,
      latitud_gps, longitud_gps, nombre_punto_gps, referencia, unidad_encargada, 
      fecha_reporte, fecha_evento, estado, grupo, turno
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`;

    const [resOcurrencia] = await connection.query(sqlOcurrencia, [
      descripcion || "Fin de Servicio",
      hora_alerta || null,
      hora_alerta || null,
      hora_alerta || null,
      Number(id_lugar),
      Number(id_usuario),
      Number(id_modalidad),
      Number(id_modalidad),
      id_origen ? Number(id_origen) : 9,
      latitud_gps || 0,
      longitud_gps || 0,
      nombre_punto_gps || "",
      referencia || "",
   unidad_encargada || null,
      fechaReportePeru,
      fecha_evento,
      estadoOcurrencia || "PENDIENTE",
      grupo || null,
      turno || null,
    ]);

    const id_nueva_ocurrencia = resOcurrencia.insertId;

    if (Array.isArray(vehiculos_detalle) && vehiculos_detalle.length > 0) {
      for (const v of vehiculos_detalle) {
        const id_unidad = v.id_unidad;
        const odometro_final_ingresado = v.odometro_inicial ? parseInt(v.odometro_inicial, 10) : 0;
        const id_tipo_vehiculo = v.id_tipo_vehiculo || 2;

        const fechaOperativaCierre = calcularFechaOperativa(
          fecha_evento,
          hora_alerta || "00:00",
          "FIN",
          id_tipo_vehiculo,
          turno
        );

        // Busca el INICIO previo abierto que NO tenga ya un FIN posterior
        const [inicioPrevio] = await connection.query(
          `SELECT ini.odometro_inicial
           FROM ocurrencia_vehiculo_detalle ini
           WHERE ini.id_unidad = ?
             AND ini.odometro_inicial IS NOT NULL
             AND ini.odometro_final IS NULL
             AND DATE(ini.fecha_asignacion) <= ?
             AND NOT EXISTS (
               SELECT 1
               FROM ocurrencia_vehiculo_detalle fin
               WHERE fin.id_unidad = ini.id_unidad
                 AND fin.odometro_final IS NOT NULL
                 AND fin.odometro_inicial IS NULL
                 AND (
                   fin.fecha_asignacion > ini.fecha_asignacion
                   OR (fin.fecha_asignacion = ini.fecha_asignacion AND fin.id_detalle > ini.id_detalle)
                 )
             )
           ORDER BY ini.fecha_asignacion DESC, ini.id_detalle DESC
           LIMIT 1`,
          [id_unidad, fechaOperativaCierre]
        );

        let kilometraje_recorrido = null;
        let estado_cierre = "AUDITORIA_SOLO_FIN";

        if (inicioPrevio.length > 0) {
          const odomInicio = parseInt(inicioPrevio[0].odometro_inicial, 10);
          kilometraje_recorrido = odometro_final_ingresado - odomInicio;
          estado_cierre = kilometraje_recorrido < 0 ? "AUDITORIA_ODOMETRO_NEGATIVO" : "REGISTRADO";
        }

        await connection.query(
          `INSERT INTO ocurrencia_vehiculo_detalle 
          (id_ocurrencia, id_tipo_vehiculo, id_unidad, odometro_final, kilometraje_recorrido, estado_cierre, fecha_asignacion) 
          VALUES (?, ?, ?, ?, ?, ?, ?)`,
          [
            id_nueva_ocurrencia,
            id_tipo_vehiculo,
            id_unidad,
            odometro_final_ingresado,
            kilometraje_recorrido,
            estado_cierre,
            `${fechaOperativaCierre} ${hora_alerta || "00:00:00"}`,
          ]
        );
      }
    }

    const { fotosYaSubidas, fotosPendientesSubir } = clasificarFotosRegistro(id_nueva_ocurrencia, fotos);
    if (fotosYaSubidas.length > 0) {
      await connection.query(
        "INSERT INTO foto_ocurrencia_registro (id_ocurrencia, url_imagen, public_id) VALUES ?",
        [fotosYaSubidas]
      );
    }

    await connection.commit();
    res.status(201).json({
      success: true,
      message: "Servicio finalizado correctamente.",
      id: id_nueva_ocurrencia,
    });

    if (fotosPendientesSubir.length > 0) {
      procesarYSubirFotosSegundoPlano(
        id_nueva_ocurrencia,
        fotosPendientesSubir,
        db,
        id_modalidad,
        fecha_evento
      ).catch((err) => {
        console.error("🔴 Error en segundo plano de fotos (finalizar-servicio):", err.message);
      });
    }
  } catch (error) {
    if (connection) {
      try {
        await connection.rollback();
      } catch (rbErr) {
        console.error("🔴 Error en rollback:", rbErr.message);
      }
    }
    console.error("🔴 ERROR EN FIN DE SERVICIO:", error.message);
    if (!res.headersSent) {
      res.status(500).json({ success: false, error: "Error al finalizar servicio." });
    }
  } finally {
    if (connection) connection.release();
  }
});


// ==========================================
// ENDPOINT: ACTUALIZAR / CORREGIR ODÓMETRO (INICIO O FIN)
// ==========================================
// ==========================================
// ENDPOINT: ACTUALIZAR / CORREGIR ODÓMETRO (INICIO O FIN)
// ==========================================
app.put("/api/vehiculo/actualizar-odometro", async (req, res) => {
  let connection;

  try {
    console.log("✏️ PETICIÓN RECIBIDA (Actualizar Odómetro):", req.body);

    const { id_detalle, nuevo_odometro, tipo_registro } = req.body; 
    // tipo_registro debe ser 'INICIO' o 'FIN'

    if (!id_detalle || nuevo_odometro === undefined || !tipo_registro) {
      return res.status(400).json({ success: false, error: "Faltan parámetros obligatorios (id_detalle, nuevo_odometro, tipo_registro)" });
    }

    connection = await db.getConnection();
    await connection.beginTransaction();

    const odomValor = parseInt(nuevo_odometro);

    if (tipo_registro === 'INICIO') {
      // 1. Actualizamos el odómetro inicial en la fila de INICIO
      await connection.query(
        `UPDATE ocurrencia_vehiculo_detalle SET odometro_inicial = ? WHERE id_detalle = ?`,
        [odomValor, id_detalle]
      );

      // 2. Buscamos los datos de este inicio para localizar su FIN asociado
      const [detalleInicio] = await connection.query(
        `SELECT id_unidad, fecha_asignacion FROM ocurrencia_vehiculo_detalle WHERE id_detalle = ?`,
        [id_detalle]
      );

      if (detalleInicio.length > 0) {
        const { id_unidad, fecha_asignacion } = detalleInicio[0];

        // Buscamos el FIN posterior de esta misma unidad
        const [finAsociado] = await connection.query(
          `SELECT id_detalle, odometro_final FROM ocurrencia_vehiculo_detalle 
           WHERE id_unidad = ? AND odometro_final IS NOT NULL AND odometro_inicial IS NULL AND fecha_asignacion > ? 
           ORDER BY fecha_asignacion ASC LIMIT 1`,
          [id_unidad, fecha_asignacion]
        );

        if (finAsociado.length > 0) {
          const odomFinal = parseInt(finAsociado[0].odometro_final);
          const kilometraje_recorrido = odomFinal - odomValor;
          
          // Evaluamos el ENUM oficial correspondiente
          let estado_cierre = 'REGISTRADO';
          if (kilometraje_recorrido < 0) {
            estado_cierre = 'AUDITORIA_ODOMETRO_NEGATIVO';
          }

          // Actualizamos físicamente el kilometraje y el estado en la fila del FIN
          await connection.query(
            `UPDATE ocurrencia_vehiculo_detalle 
             SET kilometraje_recorrido = ?, estado_cierre = ? 
             WHERE id_detalle = ?`,
            [kilometraje_recorrido, estado_cierre, finAsociado[0].id_detalle]
          );

          console.log(`🔄 Fila de FIN (${finAsociado[0].id_detalle}) actualizada en cascada. Recorrido: ${kilometraje_recorrido}, Estado: ${estado_cierre}`);
        }
      }

    } else if (tipo_registro === 'FIN') {
      // 1. Buscamos la unidad y fecha de este FIN para localizar su INICIO previo
      const [detalleFin] = await connection.query(
        `SELECT id_unidad, fecha_asignacion FROM ocurrencia_vehiculo_detalle WHERE id_detalle = ?`,
        [id_detalle]
      );

      if (detalleFin.length > 0) {
        const { id_unidad, fecha_asignacion } = detalleFin[0];

        // Buscamos el INICIO previo válido
        const [inicioPrevio] = await connection.query(
          `SELECT odometro_inicial FROM ocurrencia_vehiculo_detalle 
           WHERE id_unidad = ? AND odometro_inicial IS NOT NULL AND odometro_final IS NULL AND fecha_asignacion <= ? 
           ORDER BY fecha_asignacion DESC LIMIT 1`,
          [id_unidad, fecha_asignacion]
        );

        let kilometraje_recorrido = null;
        let estado_cierre = 'AUDITORIA_SOLO_FIN';

        if (inicioPrevio.length > 0) {
          const odomInicio = parseInt(inicioPrevio[0].odometro_inicial);
          kilometraje_recorrido = odomValor - odomInicio;

          if (kilometraje_recorrido < 0) {
            estado_cierre = 'AUDITORIA_ODOMETRO_NEGATIVO';
          } else {
            estado_cierre = 'REGISTRADO';
          }
        }

        // 2. Actualizamos el FIN con su nuevo odómetro final, recorrido y estado correcto
        await connection.query(
          `UPDATE ocurrencia_vehiculo_detalle 
           SET odometro_final = ?, kilometraje_recorrido = ?, estado_cierre = ? 
           WHERE id_detalle = ?`,
          [odomValor, kilometraje_recorrido, estado_cierre, id_detalle]
        );

        console.log(`✅ Fila de FIN (${id_detalle}) actualizada directamente. Recorrido: ${kilometraje_recorrido}, Estado: ${estado_cierre}`);
      }
    }

    await connection.commit();
    res.json({ success: true, message: "Odómetro y cálculos actualizados correctamente en el sistema." });

  } catch (error) {
    if (connection) await connection.rollback();
    console.error("🔴 ERROR EN ACTUALIZACIÓN DE ODÓMETRO:", error.message);
    res.status(400).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});
// ==========================================
// 4. ENDPOINT: CONSOLIDADO PARA SEGUIMIENTO (Dashboard / Reporte km recorridos)
// ==========================================
// ==========================================
// 4. ENDPOINT CORREGIDO: CONSOLIDADO PARA SEGUIMIENTO (Histórico / Kilometraje)
// ==========================================
app.get("/api/vehiculo/consolidado-seguimiento", async (req, res) => {
  try {
    const { fecha_inicio, fecha_fin, turno } = req.query;

    let filtros = [];
    let params = [];

    if (fecha_inicio && fecha_fin) {
      filtros.push("DATE(o.fecha_evento) BETWEEN ? AND ?");
      params.push(fecha_inicio, fecha_fin);
    }
    if (turno) {
      filtros.push("o.turno = ?");
      params.push(turno);
    }

    let whereClause = filtros.length > 0 ? "WHERE " + filtros.join(" AND ") : "";

    const query = `
      SELECT 
          d.id_detalle,
          CONCAT('UNIDAD ', d.id_unidad) AS placa,
          o.fecha_evento,
          o.turno,
          CONCAT('Usuario ID: ', o.id_usuario) AS personal,
          d.odometro_inicial,
          d.odometro_final,
          CASE 
              WHEN d.odometro_inicial IS NULL THEN 0
              WHEN d.odometro_final IS NULL THEN 0
              ELSE (d.odometro_final - d.odometro_inicial)
          END AS kilometros_recorridos,
          d.estado_cierre,
          o.descripcion AS tipo_movimiento
      FROM ocurrencia_vehiculo_detalle d
      JOIN ocurrencia_registro o ON d.id_ocurrencia = o.id_ocurrencia
      ${whereClause}
      ORDER BY d.fecha_asignacion DESC
      LIMIT 200;
    `;

    const [rows] = await db.query(query, params);
    res.json({ success: true, data: rows });
  } catch (error) {
    console.error("Error al obtener consolidado:", error);
    res.status(500).json({ success: false, error: error.message });
  }
});
// Ruta para obtener el estado de monitoreo de todas las unidades en tiempo real
app.get("/api/vehiculo/monitoreo-unidades", async (req, res) => {
  try {
    const queryMonitoreo = `
            SELECT 
                u.id_unidad,
                u.placa AS unidad_placa,
                CASE 
                    WHEN u.id_tipo_vehiculo = 1 THEN 'MOTOCICLETA'
                    WHEN u.id_tipo_vehiculo = 2 THEN 'CAMIONETA'
                    ELSE 'OTRO VEHÍCULO / SCOOTER'
                END AS tipo_unidad,
                
                -- Determina el estado actual para pintar en el sistema
                CASE 
                    WHEN ovd.id_detalle IS NOT NULL AND TIMESTAMPDIFF(HOUR, ovd.fecha_asignacion, NOW()) <= 8 THEN 'OPERATIVO (EN RUTA)'
                    WHEN ovd.id_detalle IS NOT NULL AND TIMESTAMPDIFF(HOUR, ovd.fecha_asignacion, NOW()) > 8 THEN 'ALERTA (SERVICIO PROLONGADO)'
                    ELSE 'DISPONIBLE (EN BASE)'
                END AS estado_servicio,

                -- Código de color sugerido para pintar el recuadro directamente
                CASE 
                    WHEN ovd.id_detalle IS NOT NULL AND TIMESTAMPDIFF(HOUR, ovd.fecha_asignacion, NOW()) <= 8 THEN '#28A745' -- Verde (Normal)
                    WHEN ovd.id_detalle IS NOT NULL AND TIMESTAMPDIFF(HOUR, ovd.fecha_asignacion, NOW()) > 8 AND TIMESTAMPDIFF(HOUR, ovd.fecha_asignacion, NOW()) <= 16 THEN '#FFC107' -- Ámbar (Alerta Relevo)
                    WHEN ovd.id_detalle IS NOT NULL AND TIMESTAMPDIFF(HOUR, ovd.fecha_asignacion, NOW()) > 16 THEN '#DC3545' -- Rojo (Crítico)
                    ELSE '#6C757D' -- Gris (Disponible/Sin iniciar servicio)
                END AS color_hex,

                ovd.tipo_asignacion AS ultimo_turno_activo,
                ovd.odometro_inicial AS odometro_salida,
                ovd.fecha_asignacion AS fecha_hora_salida,
                TIMESTAMPDIFF(HOUR, ovd.fecha_asignacion, NOW()) AS horas_transcurridas_sin_relevo,
                
                CASE 
                    WHEN ovd.id_detalle IS NULL THEN 'UNIDAD EN BASE - LISTA PARA ASIGNAR'
                    WHEN TIMESTAMPDIFF(HOUR, ovd.fecha_asignacion, NOW()) <= 8 THEN 'UNIDAD OPERANDO DENTRO DEL TURNO NORMAL'
                    WHEN TIMESTAMPDIFF(HOUR, ovd.fecha_asignacion, NOW()) > 8 AND TIMESTAMPDIFF(HOUR, ovd.fecha_asignacion, NOW()) <= 16 THEN 'ALERTA: RELEVO NO REGISTRADO / TURNO TERMINADO'
                    ELSE 'CRÍTICO: UNIDAD ABANDONADA / INOPERATIVA SIN REPORTAR'
                END AS diagnostico_auditoria
            FROM unidad u
            LEFT JOIN de_ocurrencia_vehiculo_detalle ovd 
                ON u.id_unidad = ovd.id_unidad AND ovd.odometro_final IS NULL
            ORDER BY estado_servicio DESC, horas_transcurridas_sin_relevo DESC;
        `;

    // Ejecutamos la consulta en la base de datos
    const [rows] = await db.query(queryMonitoreo);

    // Retornamos el listado completo procesado
    res.status(200).json(rows);
  } catch (error) {
    console.error("Error en monitoreo de unidades:", error);
    res.status(500).json({
      error: "Error al obtener el reporte de auditoría en tiempo real.",
    });
  }
});






app.put("/ocurrencias/editar-sipcopse/:id_ocurrencia", async (req, res) => {
  let connection;
  try {
    const { id_ocurrencia } = req.params;
    const { id_modalidad } = req.body;

    // VALIDAR QUE EL CAMPO NO ESTÉ VACÍO O NULO
    if (
      id_modalidad === undefined ||
      id_modalidad === null ||
      id_modalidad === ""
    ) {
      return res.status(400).json({
        success: false,
        error: "EL ID DE MODALIDAD ES OBLIGATORIO",
      });
    }

    connection = await db.getConnection();
    await connection.beginTransaction();

    // 1. VERIFICAR SI LA OCURRENCIA REALMENTE EXISTE
    const [rows] = await connection.query(
      `SELECT id_ocurrencia FROM ocurrencia_registro WHERE id_ocurrencia = ?`,
      [id_ocurrencia],
    );

    if (!rows || rows.length === 0) {
      throw new Error("LA OCURRENCIA NO EXISTE");
    }

    // 2. VERIFICAR SI LA MODALIDAD EXISTE EN EL CATÁLOGO
    const [modalidadRows] = await connection.query(
      `SELECT id FROM cat_modalidad WHERE id = ?`,
      [id_modalidad],
    );

    if (!modalidadRows || modalidadRows.length === 0) {
      throw new Error("LA MODALIDAD SELECCIONADA NO ES VÁLIDA");
    }

    // 3. ACTUALIZAR ÚNICAMENTE EL ID_MODALIDAD EN LA TABLA OCURRENCIA_REGISTRO
    await connection.query(
      `UPDATE ocurrencia_registro 
       SET id_modalidad = ? 
       WHERE id_ocurrencia = ?`,
      [id_modalidad, id_ocurrencia],
    );

    await connection.commit();
    res.status(200).json({
      success: true,
      message: "MODALIDAD ACTUALIZADA CORRECTAMENTE",
    });
  } catch (error) {
    if (connection) await connection.rollback();
    console.error("🔴 ERROR AL EDITAR MODALIDAD:", error.message);
    res
      .status(400)
      .json({ success: false, error: error.message.toUpperCase() });
  } finally {
    if (connection) connection.release();
  }
});
app.put("/ocurrencias/editar-sipcop/:id_ocurrencia", async (req, res) => {
  let connection;
  try {
    const { id_ocurrencia } = req.params;
    const { id_modalidad } = req.body;

    // VALIDAR QUE EL CAMPO NO ESTÉ VACÍO O NULO
    if (
      id_modalidad === undefined ||
      id_modalidad === null ||
      id_modalidad === ""
    ) {
      return res.status(400).json({
        success: false,
        error: "EL ID DE MODALIDAD ES OBLIGATORIO",
      });
    }

    connection = await db.getConnection();
    await connection.beginTransaction();

    // 1. VERIFICAR SI LA OCURRENCIA REALMENTE EXISTE
    const [rows] = await connection.query(
      `SELECT id_ocurrencia FROM ocurrencia_registro WHERE id_ocurrencia = ?`,
      [id_ocurrencia],
    );

    if (!rows || rows.length === 0) {
      throw new Error("LA OCURRENCIA NO EXISTE");
    }

    // 2. VERIFICAR SI LA MODALIDAD EXISTE EN EL CATÁLOGO
    const [modalidadRows] = await connection.query(
      `SELECT id FROM cat_modalidad WHERE id = ?`,
      [id_modalidad],
    );

    if (!modalidadRows || modalidadRows.length === 0) {
      throw new Error("LA MODALIDAD SELECCIONADA NO ES VÁLIDA");
    }

    // 3. ACTUALIZAR ÚNICAMENTE EL ID_MODALIDAD EN LA TABLA OCURRENCIA_REGISTRO
    await connection.query(
      `UPDATE ocurrencia_registro 
       SET id_modalidad = ? 
       WHERE id_ocurrencia = ?`,
      [id_modalidad, id_ocurrencia],
    );

    await connection.commit();
    res.status(200).json({
      success: true,
      message: "MODALIDAD ACTUALIZADA CORRECTAMENTE",
    });
  } catch (error) {
    if (connection) await connection.rollback();
    console.error("🔴 ERROR AL EDITAR MODALIDAD:", error.message);
    res
      .status(400)
      .json({ success: false, error: error.message.toUpperCase() });
  } finally {
    if (connection) connection.release();
  }
});

app.put(
  "/ocurrencias/editarseguro1-sipcop/:id_ocurrencia",
  async (req, res) => {
    let connection;
    try {
      const { id_ocurrencia } = req.params;
      const { id_modalidad, nombre_agresor, placa_agresor, edad } = req.body;

      // VALIDAR QUE EL ID DE MODALIDAD NO ESTÉ VACÍO O NULO
      if (
        id_modalidad === undefined ||
        id_modalidad === null ||
        id_modalidad === ""
      ) {
        return res.status(400).json({
          success: false,
          error: "EL ID DE MODALIDAD ES OBLIGATORIO",
        });
      }

      connection = await db.getConnection();
      await connection.beginTransaction();

      // 1. VERIFICAR SI LA OCURRENCIA REALMENTE EXISTE
      const [rows] = await connection.query(
        `SELECT id_ocurrencia FROM ocurrencia_registro WHERE id_ocurrencia = ?`,
        [id_ocurrencia],
      );

      if (!rows || rows.length === 0) {
        throw new Error("LA OCURRENCIA NO EXISTE");
      }

      // 2. VERIFICAR SI LA MODALIDAD EXISTE EN EL CATÁLOGO
      const [modalidadRows] = await connection.query(
        `SELECT id FROM cat_modalidad WHERE id = ?`,
        [id_modalidad],
      );

      if (!modalidadRows || modalidadRows.length === 0) {
        throw new Error("LA MODALIDAD SELECCIONADA NO ES VÁLIDA");
      }

      // 3. ACTUALIZAR ÚNICAMENTE EL ID_MODALIDAD EN LA TABLA OCURRENCIA_REGISTRO
      await connection.query(
        `UPDATE ocurrencia_registro 
       SET id_modalidad = ? 
       WHERE id_ocurrencia = ?`,
        [id_modalidad, id_ocurrencia],
      );

      // 4. INSERTAR EN LA TABLA DETALLE DE AGRESORES
      await connection.query(
        `INSERT INTO detalle_agresores_ocurrencia (id_ocurrencia, nombre_agresor, placa_agresor, edad) 
       VALUES (?, ?, ?, ?)`,
        [id_ocurrencia, nombre_agresor, placa_agresor, edad],
      );

      await connection.commit();
      res.status(200).json({
        success: true,
        message: "MODALIDAD ACTUALIZADA Y AGRESOR REGISTRADO CORRECTAMENTE",
      });
    } catch (error) {
      if (connection) await connection.rollback();
      console.error("🔴 ERROR AL EDITAR MODALIDAD:", error.message);
      res
        .status(400)
        .json({ success: false, error: error.message.toUpperCase() });
    } finally {
      if (connection) connection.release();
    }
  },
);
// --- PROGRAMACIÓN (CRON) ---
app.put(
  "/ocurrencias/editarseguro2-sipcop/:id_ocurrencia",
  async (req, res) => {
    let connection;
    try {
      const { id_ocurrencia } = req.params;
      const { id_modalidad, victimas, agresores } = req.body;

      // VALIDAR QUE EL ID DE MODALIDAD NO ESTÉ VACÍO O NULO
      if (
        id_modalidad === undefined ||
        id_modalidad === null ||
        id_modalidad === ""
      ) {
        return res.status(400).json({
          success: false,
          error: "EL ID DE MODALIDAD ES OBLIGATORIO",
        });
      }

      connection = await db.getConnection();
      await connection.beginTransaction();

      // 1. VERIFICAR SI LA OCURRENCIA REALMENTE EXISTE
      const [rows] = await connection.query(
        `SELECT id_ocurrencia FROM ocurrencia_registro WHERE id_ocurrencia = ?`,
        [id_ocurrencia],
      );

      if (!rows || rows.length === 0) {
        throw new Error("LA OCURRENCIA NO EXISTE");
      }

      // 2. VERIFICAR SI LA MODALIDAD EXISTE EN EL CATÁLOGO
      const [modalidadRows] = await connection.query(
        `SELECT id FROM cat_modalidad WHERE id = ?`,
        [id_modalidad],
      );

      if (!modalidadRows || modalidadRows.length === 0) {
        throw new Error("LA MODALIDAD SELECCIONADA NO ES VÁLIDA");
      }

      // 3. ACTUALIZAR ÚNICAMENTE LA MODALIDAD EN LA TABLA OCURRENCIA_REGISTRO
      await connection.query(
        `UPDATE ocurrencia_registro 
       SET id_modalidad = ? 
       WHERE id_ocurrencia = ?`,
        [id_modalidad, id_ocurrencia],
      );

      // 4. INSERTAR VÍCTIMAS (INCLUYENDO EL id_relacion_v SELECCIONADO)
      if (Array.isArray(victimas) && victimas.length > 0) {
        for (const vic of victimas) {
          await connection.query(
            `INSERT INTO detalle_victimas_ocurrencia (id_ocurrencia, nombre_victima, placa_victima, edad, id_relacion_v) 
           VALUES (?, ?, ?, ?, ?)`,
            [
              id_ocurrencia,
              vic.nombre_victima || null,
              vic.placa_victima || null,
              vic.edad || null,
              vic.id_relacion_v || null,
            ],
          );
        }
      }

      // 5. INSERTAR AGRESORES (SI SE AGREGARON)
      if (Array.isArray(agresores) && agresores.length > 0) {
        for (const agr of agresores) {
          await connection.query(
            `INSERT INTO detalle_agresores_ocurrencia (id_ocurrencia, nombre_agresor, placa_agresor, edad) 
           VALUES (?, ?, ?, ?)`,
            [
              id_ocurrencia,
              agr.nombre_agresor || null,
              agr.placa_agresor || null,
              agr.edad || null,
            ],
          );
        }
      }

      await connection.commit();
      res.status(200).json({
        success: true,
        message: "REGISTRO ACTUALIZADO CORRECTAMENTE",
      });
    } catch (error) {
      if (connection) await connection.rollback();
      console.error("🔴 ERROR AL EDITAR OCURRENCIA:", error.message);
      res
        .status(400)
        .json({ success: false, error: error.message.toUpperCase() });
    } finally {
      if (connection) connection.release();
    }
  },
);
// --- ADICIONAR 4 CAMPOS EDITAR DEL SIPCOP ---
app.put(
  "/ocurrencias/editarseguro-sipcop4/:id_ocurrencia",
  async (req, res) => {
    let connection;
    try {
      const { id_ocurrencia } = req.params;

      console.log("📥 REQ.BODY RECIBIDO:", JSON.stringify(req.body, null, 2));

      const {
        id_modalidad,
        id_resultado_real,
        id_resultado,
        id_consecuencia_real,
        id_consecuencia,
        id_lugar_real,
        id_lugarsip,
        id_medio_real,
        id_medio,
        victimas,
        agresores,
      } = req.body;

      // RESOLVER EL VALOR FINAL (Si no se manda el campo, toma null)
      const finalModalidad =
        id_modalidad !== undefined && id_modalidad !== "" ? id_modalidad : null;
      const finalResultado =
        id_resultado_real !== undefined ? id_resultado_real : id_resultado;
      const finalConsecuencia =
        id_consecuencia_real !== undefined
          ? id_consecuencia_real
          : id_consecuencia;
      const finalLugar =
        id_lugar_real !== undefined ? id_lugar_real : id_lugarsip;
      const finalMedio = id_medio_real !== undefined ? id_medio_real : id_medio;

      connection = await db.getConnection();
      await connection.beginTransaction();

      // 1. VERIFICAR SI LA OCURRENCIA REALMENTE EXISTE
      const [rows] = await connection.query(
        `SELECT id_ocurrencia FROM ocurrencia_registro WHERE id_ocurrencia = ?`,
        [id_ocurrencia],
      );

      if (!rows || rows.length === 0) {
        return res.status(404).json({
          success: false,
          error: "LA OCURRENCIA NO EXISTE",
        });
      }

      // 2. VALIDAR MODALIDAD SOLO SI EL USUARIO LA HA ENVIADO
      if (finalModalidad !== null) {
        const [modalidadRows] = await connection.query(
          `SELECT id FROM cat_modalidad WHERE id = ?`,
          [finalModalidad],
        );
        if (!modalidadRows || modalidadRows.length === 0) {
          return res.status(400).json({
            success: false,
            error: "LA MODALIDAD SELECCIONADA NO ES VÁLIDA",
          });
        }
      }

      // PARÁMETROS PARA EL UPDATE PARCIAL
      const paramsUpdate = [
        finalModalidad,
        finalResultado !== undefined && finalResultado !== ""
          ? finalResultado
          : null,
        finalConsecuencia !== undefined && finalConsecuencia !== ""
          ? finalConsecuencia
          : null,
        finalLugar !== undefined && finalLugar !== "" ? finalLugar : null,
        finalMedio !== undefined && finalMedio !== "" ? finalMedio : null,
        id_ocurrencia,
      ];

    

      // 3. ACTUALIZAR USANDO COALESCE (SI EL NUEVO VALOR ES NULO, MANTIENE EL ANTERIOR)
      await connection.query(
        `UPDATE ocurrencia_registro 
       SET id_modalidad = COALESCE(?, id_modalidad), 
           id_resultado_real = COALESCE(?, id_resultado_real), 
           id_consecuencia_real = COALESCE(?, id_consecuencia_real), 
           id_lugar_real = COALESCE(?, id_lugar_real), 
           id_medio_real = COALESCE(?, id_medio_real) 
       WHERE id_ocurrencia = ?`,
        paramsUpdate,
      );

      // 4. GESTIÓN DE VÍCTIMAS (Solo borrar e insertar si el array viene definido y trae elementos,
      // o si prefieres reemplazarlo por completo solo cuando el usuario interactúe con él)
      if (Array.isArray(victimas)) {
        await connection.query(
          `DELETE FROM detalle_victimas_ocurrencia WHERE id_ocurrencia = ?`,
          [id_ocurrencia],
        );
        if (victimas.length > 0) {
          for (const vic of victimas) {
            await connection.query(
              `INSERT INTO detalle_victimas_ocurrencia (id_ocurrencia, nombre_victima, placa_victima, edad, id_relacion_v) 
             VALUES (?, ?, ?, ?, ?)`,
              [
                id_ocurrencia,
                vic.nombre_victima || null,
                vic.placa_victima || null,
                vic.edad || null,
                vic.id_relacion_v || null,
              ],
            );
          }
        }
      }

      // 5. GESTIÓN DE AGRESORES
      if (Array.isArray(agresores)) {
        await connection.query(
          `DELETE FROM detalle_agresores_ocurrencia WHERE id_ocurrencia = ?`,
          [id_ocurrencia],
        );
        if (agresores.length > 0) {
          for (const agr of agresores) {
            await connection.query(
              `INSERT INTO detalle_agresores_ocurrencia (id_ocurrencia, nombre_agresor, placa_agresor, edad) 
             VALUES (?, ?, ?, ?)`,
              [
                id_ocurrencia,
                agr.nombre_agresor || null,
                agr.placa_agresor || null,
                agr.edad || null,
              ],
            );
          }
        }
      }

      await connection.commit();
      console.log(
        "✅ TRANSACCIÓN EXITOSA: REGISTRO ACTUALIZADO DE FORMA PERSISTENTE.",
      );
      return res.status(200).json({
        success: true,
        message: "REGISTRO ACTUALIZADO CORRECTAMENTE",
      });
    } catch (error) {
      if (connection) await connection.rollback();
      console.error("🔴 ERROR CRÍTICO AL EDITAR OCURRENCIA:", error.message);
      return res.status(500).json({
        success: false,
        error: error.message.toUpperCase(),
      });
    } finally {
      if (connection) connection.release();
    }
  },
);

// --- ADICIONAR 5 CAMPOS EDITAR DEL SIPCOP ---
app.put("/ocurrencias/editarseguro-sipcop/:id_ocurrencia", async (req, res) => {
  let connection;
  try {
    const { id_ocurrencia } = req.params;
    const {
      id_modalidad,
      id_resultado_real,
      id_resultado,
      id_consecuencia_real,
      id_consecuencia,
      id_lugar_real,
      id_lugarsip,
      id_medio_real,
      id_medio,
      victimas,
      agresores,
      estado,
      patrimonio_real,
      arresto_ciudadano,
    } = req.body || {};

    const finalModalidad = id_modalidad !== undefined && id_modalidad !== "" ? id_modalidad : null;
    const finalResultado = id_resultado_real !== undefined ? id_resultado_real : id_resultado;
    const finalConsecuencia = id_consecuencia_real !== undefined ? id_consecuencia_real : id_consecuencia;
    const finalLugar = id_lugar_real !== undefined ? id_lugar_real : id_lugarsip;
    const finalMedio = id_medio_real !== undefined ? id_medio_real : id_medio;

    connection = await db.getConnection();
    await connection.beginTransaction();

    const [rows] = await connection.query(
      "SELECT id_ocurrencia FROM ocurrencia_registro WHERE id_ocurrencia = ?",
      [id_ocurrencia]
    );

    if (!rows || rows.length === 0) {
      await connection.rollback();
      return res.status(404).json({ success: false, error: "LA OCURRENCIA NO EXISTE" });
    }

    if (finalModalidad !== null) {
      const [modalidadRows] = await connection.query(
        "SELECT id FROM cat_modalidad WHERE id = ?",
        [finalModalidad]
      );
      if (!modalidadRows || modalidadRows.length === 0) {
        await connection.rollback();
        return res.status(400).json({ success: false, error: "LA MODALIDAD SELECCIONADA NO ES VÁLIDA" });
      }
    }

    await connection.query(
      `UPDATE ocurrencia_registro 
       SET id_modalidad = COALESCE(?, id_modalidad), 
           id_resultado_real = COALESCE(?, id_resultado_real), 
           id_consecuencia_real = COALESCE(?, id_consecuencia_real), 
           id_lugar_real = COALESCE(?, id_lugar_real), 
           id_medio_real = COALESCE(?, id_medio_real),
           estado = COALESCE(?, estado),
           patrimonio_real = COALESCE(?, patrimonio_real),
           arresto_ciudadano = COALESCE(?, arresto_ciudadano),
           fecha_ultima_edicion = NULL 
       WHERE id_ocurrencia = ?`,
      [
        finalModalidad,
        finalResultado !== undefined && finalResultado !== "" ? finalResultado : null,
        finalConsecuencia !== undefined && finalConsecuencia !== "" ? finalConsecuencia : null,
        finalLugar !== undefined && finalLugar !== "" ? finalLugar : null,
        finalMedio !== undefined && finalMedio !== "" ? finalMedio : null,
        estado !== undefined && estado !== "" ? estado : null,
        patrimonio_real !== undefined && patrimonio_real !== "" ? patrimonio_real : null,
        arresto_ciudadano !== undefined && arresto_ciudadano !== "" ? arresto_ciudadano : null,
        id_ocurrencia,
      ]
    );

    if (Array.isArray(victimas)) {
      await connection.query("DELETE FROM detalle_victimas_ocurrencia WHERE id_ocurrencia = ?", [id_ocurrencia]);
      if (victimas.length > 0) {
        const valuesVic = victimas.map((vic) => [
          id_ocurrencia,
          vic.nombre_victima || null,
          vic.placa_victima || null,
          vic.edad || null,
          vic.id_relacion_v || null,
        ]);
        await connection.query(
          "INSERT INTO detalle_victimas_ocurrencia (id_ocurrencia, nombre_victima, placa_victima, edad, id_relacion_v) VALUES ?",
          [valuesVic]
        );
      }
    }

    if (Array.isArray(agresores)) {
      await connection.query("DELETE FROM detalle_agresores_ocurrencia WHERE id_ocurrencia = ?", [id_ocurrencia]);
      if (agresores.length > 0) {
        const valuesAgr = agresores.map((agr) => [
          id_ocurrencia,
          agr.nombre_agresor || null,
          agr.placa_agresor || null,
          agr.edad || null,
        ]);
        await connection.query(
          "INSERT INTO detalle_agresores_ocurrencia (id_ocurrencia, nombre_agresor, placa_agresor, edad) VALUES ?",
          [valuesAgr]
        );
      }
    }

    await connection.commit();
    ocurrenciasCacheVersion++;
    return res.status(200).json({ success: true, message: "REGISTRO ACTUALIZADO CORRECTAMENTE" });
  } catch (error) {
    if (connection) {
      try { await connection.rollback(); } catch (_) {}
    }
    console.error("🔴 ERROR AL EDITAR OCURRENCIA:", error.message);
    return res.status(500).json({ success: false, error: error.message.toUpperCase() });
  } finally {
    if (connection) connection.release();
  }
});



/* jemplo para bd 
const getFiltroDinamico = (req) => {
  const { id_origen, id_tipop } = req.query;

  let filtro = "";
  let params = [];

  filtro = `
    WHERE 
      (
        -- TURNO 1 (07:00 - 15:00)
        (CURRENT_TIME() >= '07:00:00' AND CURRENT_TIME() < '15:00:00' 
         AND o.fecha_evento = CURDATE() 
         AND o.hora_repliegue >= '07:00:00' AND o.hora_repliegue < '15:00:00')
        
        OR 
        
        -- TURNO 2 (15:00 - 22:00)
        (CURRENT_TIME() >= '15:00:00' AND CURRENT_TIME() < '22:00:00' 
         AND o.fecha_evento = CURDATE() 
         AND o.hora_repliegue >= '15:00:00' AND o.hora_repliegue < '22:00:00')
        
        OR 
        
        -- TURNO 3 - PARTE NOCHE (22:00 a 23:59): Como ahorita estamos a las 23:xx hrs, 
        -- busca estrictamente los eventos de HOY a partir de las 22:00 hrs en adelante.
        (CURRENT_TIME() >= '22:00:00' 
         AND o.fecha_evento = CURDATE() 
         AND o.hora_repliegue >= '22:00:00'
        )

        OR 
        
        -- TURNO 3 - PARTE MADRUGADA (00:00 a 07:00): Si estuvieras en la madrugada (ej. a las 3:00 AM), 
        -- ahí sí busca lo que empezó AYER a las 22:00 o HOY antes de las 07:00.
        (CURRENT_TIME() < '07:00:00' 
         AND (
           (o.fecha_evento = CURDATE() - INTERVAL 1 DAY AND o.hora_repliegue >= '22:00:00')
           OR 
           (o.fecha_evento = CURDATE() AND o.hora_repliegue < '07:00:00')
         )
        )
      )
      -- Evita traer eventos futuros respecto al momento exacto
      AND TIMESTAMP(o.fecha_evento, o.hora_repliegue) <= NOW()
  `;

  if (id_origen && id_origen !== 'TODOS') {
    filtro += ` AND o.id_origen = ? `;
    params.push(id_origen);
  }
  if (id_tipop && id_tipop !== 'TODOS') {
    filtro += ` AND o.id_tipop = ? `;
    params.push(id_tipop);
  }

  return { filtro, params };
};
*/app.get("/ocurrencias/catalogos-filtros", async (req, res) => {
  try {
    const data = await obtenerConCache("cat_filtros_estadisticas", async () => {
      const [[origenes], [tiposPatrullaje]] = await Promise.all([
        db.query("SELECT id_origen, descripcion FROM origen ORDER BY descripcion ASC"),
        db.query("SELECT id_tipop, nombre FROM tipo_patrullaje ORDER BY nombre ASC"),
      ]);
      return {
        success: true,
        origenes,
        tipos_patrullaje: tiposPatrullaje,
      };
    });
    res.json(data);
  } catch (error) {
    res.status(500).json({ success: false, error: error.message });
  }
});

// Helper optimizado en Node (hora Perú exacta + query indexable sin ORs ni CURDATE UTC)
const getFiltroDinamico = (req) => {
  const { id_origen, id_tipop, id_tipo_vehiculo, excluir_origenes, excluir_tipo_vehiculo } = req.query;

  const ahoraLima = obtenerFechaHoraPeru(new Date());
  const ayerLima = obtenerFechaHoraPeru(new Date(Date.now() - 24 * 60 * 60 * 1000));
  const horaActual = ahoraLima.fechaHora.split(" ")[1]; // "HH:MM:SS"
  const esMotos = String(id_tipo_vehiculo) === "2";

  let fechaTurno = ahoraLima.fecha;
  let turnoLetra = "N";

  if (esMotos) {
    if (horaActual >= "06:00:00" && horaActual < "14:00:00") turnoLetra = "M";
    else if (horaActual >= "14:00:00" && horaActual < "22:00:00") turnoLetra = "T";
    else {
      turnoLetra = "N";
      if (horaActual < "06:00:00") fechaTurno = ayerLima.fecha;
    }
  } else {
    if (horaActual >= "07:00:00" && horaActual < "15:00:00") turnoLetra = "M";
    else if (horaActual >= "15:00:00" && horaActual < "22:00:00") turnoLetra = "T";
    else {
      turnoLetra = "N";
      if (horaActual < "07:00:00") fechaTurno = ayerLima.fecha;
    }
  }

  let filtro = esMotos
    ? "WHERE o.fecharm = ? AND o.turnrm = ?"
    : "WHERE o.fechar = ? AND o.turnr = ?";
  const params = [fechaTurno, turnoLetra];

  if (id_origen && id_origen !== "TODOS") {
    filtro += " AND o.id_origen = ?";
    params.push(id_origen);
  }

  if (excluir_origenes) {
    const idsExcluir = String(excluir_origenes)
      .split(",")
      .map((id) => Number(id.trim()))
      .filter((n) => !Number.isNaN(n) && n > 0);
    if (idsExcluir.length > 0) {
      filtro += ` AND o.id_origen NOT IN (${idsExcluir.map(() => "?").join(",")})`;
      params.push(...idsExcluir);
    }
  }

  if (id_tipop && id_tipop !== "TODOS") {
    filtro += " AND o.id_tipop = ?";
    params.push(id_tipop);
  }

  if (id_tipo_vehiculo && id_tipo_vehiculo !== "TODOS") {
    filtro += " AND ov_filtro.id_tipo_vehiculo = ?";
    params.push(id_tipo_vehiculo);
  }

  if (excluir_tipo_vehiculo) {
    const tiposExcluir = String(excluir_tipo_vehiculo)
      .split(",")
      .map((id) => Number(id.trim()))
      .filter((n) => !Number.isNaN(n) && n > 0);
    if (tiposExcluir.length > 0) {
      filtro += ` AND (ov_filtro.id_tipo_vehiculo NOT IN (${tiposExcluir.map(() => "?").join(",")}) OR ov_filtro.id_tipo_vehiculo IS NULL)`;
      params.push(...tiposExcluir);
    }
  }

  return { filtro, params };
};

app.get("/ocurrencias/estadisticas", async (req, res) => {
  try {
    const cacheKey = `est_turno_${JSON.stringify(req.query)}`;

    const data = await obtenerConCache(
      cacheKey,
      async () => {
        const { filtro, params } = getFiltroDinamico(req);

        const sqlUsuarios = `
          SELECT 
            us.id_usuario AS id,
            COALESCE(CONCAT(p.apellido_paterno, ' ', p.apellido_materno, ', ', p.nombres), 'Sin asignar') AS label,
            COUNT(DISTINCT o.id_ocurrencia) AS value
          FROM ocurrencia_registro o
          LEFT JOIN usuarios_sistema us ON o.id_usuario = us.id_usuario 
          LEFT JOIN persona p ON us.id_persona = p.id_persona
          LEFT JOIN ocurrencia_vehiculo_detalle ov_filtro ON o.id_ocurrencia = ov_filtro.id_ocurrencia
          ${filtro}
          GROUP BY us.id_usuario, p.apellido_paterno, p.apellido_materno, p.nombres
          ORDER BY value DESC
        `;

        if (req.query.solo_usuarios === "1") {
          const [usuariosRows] = await db.query(sqlUsuarios, params);
          return { success: true, por_usuario: usuariosRows, por_modalidad: [] };
        }

        const sqlModalidades = `
          SELECT 
            COALESCE(m.nombre, 'Sin modalidad') AS label,
            COUNT(DISTINCT o.id_ocurrencia) AS value
          FROM ocurrencia_registro o
          LEFT JOIN cat_modalidad m ON o.id_modalidad = m.id
          LEFT JOIN ocurrencia_vehiculo_detalle ov_filtro ON o.id_ocurrencia = ov_filtro.id_ocurrencia
          ${filtro}
          GROUP BY m.id, m.nombre
          ORDER BY value DESC
        `;

        const [[usuariosRows], [modalidadesRows]] = await Promise.all([
          db.query(sqlUsuarios, params),
          db.query(sqlModalidades, params),
        ]);

        return { success: true, por_usuario: usuariosRows, por_modalidad: modalidadesRows };
      },
      15 * 1000 // Caché corto de 15s (casi tiempo real, evita saturación al refrescar)
    );

    res.json(data);
  } catch (error) {
    res.status(500).json({ success: false, error: error.message });
  }
});

app.get("/ocurrencias/modalidades-por-usuario", async (req, res) => {
  const { id_usuario } = req.query;
  if (!id_usuario) {
    return res.status(400).json({ success: false, error: "Falta id_usuario" });
  }

  try {
    const { filtro, params } = getFiltroDinamico(req);
    const [rows] = await db.query(
      `SELECT COALESCE(m.nombre, 'Sin modalidad') AS modalidad, COUNT(DISTINCT o.id_ocurrencia) AS cantidad
       FROM ocurrencia_registro o
       LEFT JOIN cat_modalidad m ON o.id_modalidad = m.id
       LEFT JOIN ocurrencia_vehiculo_detalle ov_filtro ON o.id_ocurrencia = ov_filtro.id_ocurrencia
       ${filtro} AND o.id_usuario = ?
       GROUP BY m.id, m.nombre
       ORDER BY cantidad DESC`,
      [...params, id_usuario]
    );
    res.json({ success: true, modalidades: rows });
  } catch (error) {
    res.status(500).json({ success: false, error: error.message });
  }
});

app.get("/ocurrencias/detalle-por-modalidad", async (req, res) => {
  const { id_usuario, modalidad } = req.query;
  if (!id_usuario || !modalidad) {
    return res.status(400).json({ success: false, error: "Faltan parámetros" });
  }

  try {
    const { filtro, params } = getFiltroDinamico(req);
    const [rows] = await db.query(
      `SELECT 
         COALESCE(m.nombre, 'Sin modalidad') AS MODALIDAD, 
         COALESCE(TRIM(l.nombre_lugar), 'Sin dirección registrada') AS DIRECCIÓN_CONSOLIDADA,
         COUNT(DISTINCT o.id_ocurrencia) AS CANTIDAD
       FROM ocurrencia_registro o 
       LEFT JOIN lugar l ON o.id_lugar = l.id_lugar 
       LEFT JOIN cat_modalidad m ON o.id_modalidad = m.id
       LEFT JOIN ocurrencia_vehiculo_detalle ov_filtro ON o.id_ocurrencia = ov_filtro.id_ocurrencia
       ${filtro} AND o.id_usuario = ?
       AND (TRIM(m.nombre) = TRIM(?) OR (? = 'Sin modalidad' AND m.nombre IS NULL))
       GROUP BY COALESCE(TRIM(l.nombre_lugar), 'Sin dirección registrada'), m.nombre
       ORDER BY CANTIDAD DESC`,
      [...params, id_usuario, modalidad, modalidad]
    );
    res.json({ success: true, direcciones: rows });
  } catch (error) {
    res.status(500).json({ success: false, error: error.message });
  }
});

app.get("/ocurrencias/vehiculos-por-usuario", async (req, res) => {
  const { id_usuario } = req.query; 
  if (!id_usuario) return res.status(400).json({ success: false, error: "Falta id_usuario" });

  let connection;
  try {
    connection = await db.getConnection();
    const { filtro, params } = getFiltroDinamico(req);
    
    const [rows] = await connection.query(`
      SELECT 
        COALESCE(tv.descripcion, 'Sin vehículo') AS tipo_vehiculo, 
        COUNT(o.id_ocurrencia) AS cantidad
      FROM ocurrencia_registro o
      LEFT JOIN ocurrencia_vehiculo_detalle ov ON o.id_ocurrencia = ov.id_ocurrencia
      LEFT JOIN tipo_vehiculo tv ON ov.id_tipo_vehiculo = tv.id_tipo_vehiculo
      LEFT JOIN ocurrencia_vehiculo_detalle ov_filtro ON o.id_ocurrencia = ov_filtro.id_ocurrencia
      ${filtro} AND o.id_usuario = ?
      GROUP BY tv.id_tipo_vehiculo, tv.descripcion 
      ORDER BY cantidad DESC;
    `, [...params, id_usuario]);

    res.json({ success: true, vehiculos: rows });
  } catch (error) {
    res.status(500).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});

app.get("/ocurrencias/detalle-por-vehiculo", async (req, res) => {
  const { id_usuario, tipo_vehiculo } = req.query;
  if (!id_usuario || !tipo_vehiculo) return res.status(400).json({ success: false, error: "Faltan parámetros" });

  let connection;
  try {
    connection = await db.getConnection();
    const { filtro, params } = getFiltroDinamico(req);
    
    const [rows] = await connection.query(`
      SELECT 
        COALESCE(tv.descripcion, 'Sin vehículo') AS TIPO_VEHICULO, 
        COALESCE(TRIM(l.nombre_lugar), 'Sin dirección registrada') AS DIRECCIÓN_CONSOLIDADA,
        COUNT(o.id_ocurrencia) AS CANTIDAD
      FROM ocurrencia_registro o 
      LEFT JOIN lugar l ON o.id_lugar = l.id_lugar 
      LEFT JOIN ocurrencia_vehiculo_detalle ov ON o.id_ocurrencia = ov.id_ocurrencia
      LEFT JOIN tipo_vehiculo tv ON ov.id_tipo_vehiculo = tv.id_tipo_vehiculo
      LEFT JOIN ocurrencia_vehiculo_detalle ov_filtro ON o.id_ocurrencia = ov_filtro.id_ocurrencia
      ${filtro} AND o.id_usuario = ?
      AND (TRIM(tv.descripcion) = TRIM(?) OR (? = 'Sin vehículo' && tv.descripcion IS NULL))
      GROUP BY COALESCE(TRIM(l.nombre_lugar), 'Sin dirección registrada'), tv.descripcion
      ORDER BY CANTIDAD DESC;
    `, [...params, id_usuario, tipo_vehiculo, tipo_vehiculo]);

    res.json({ success: true, direcciones: rows });
  } catch (error) {
    res.status(500).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});


app.get("/ocurrencias/estadisticas-mensuales3", async (req, res) => {
  try {
    const { fechaHora } = obtenerFechaHoraPeru();
    const [anioActualStr, mesActualStr] = fechaHora.split(" ")[0].split("-");

    const mesNum = Math.min(Math.max(1, parseInt(req.query.mes, 10) || Number(mesActualStr)), 12);
    const anioNum = Math.min(Math.max(2020, parseInt(req.query.anio, 10) || Number(anioActualStr)), 2100);
const grupoParam = String(req.query.grupo || "").trim();
const grupoFiltro = ["1", "2", "3", "4"].includes(grupoParam) ? grupoParam : null;
    const idModalidad = req.query.id_modalidad ? parseInt(req.query.id_modalidad, 10) : null;
    const idOrigen = req.query.id_origen ? parseInt(req.query.id_origen, 10) : null;
    const modo = req.query.modo === "normal" ? "normal" : "turnos";
    const busqueda = String(req.query.busqueda || "").trim();

    // Lista blanca de orígenes permitidos (ej: ?origenes=1,5,6,7,11)
    const origenesPermitidos = req.query.origenes
      ? String(req.query.origenes)
          .split(",")
          .map((n) => parseInt(n.trim(), 10))
          .filter((n) => !Number.isNaN(n) && n > 0)
      : [];

    const limitNum = Math.min(Math.max(1, parseInt(req.query.limit, 10) || 200), 500);
    const pageNum = Math.max(1, parseInt(req.query.page, 10) || 1);
    const offsetNum = (pageNum - 1) * limitNum;

    const campoFecha = modo === "normal" ? "o.fecha_evento" : "o.fechar";

    const fechaInicio = `${anioNum}-${String(mesNum).padStart(2, "0")}-01`;
    const nextMes = mesNum === 12 ? 1 : mesNum + 1;
    const nextAnio = mesNum === 12 ? anioNum + 1 : anioNum;
    const fechaFin = `${nextAnio}-${String(nextMes).padStart(2, "0")}-01`;

    const origKey = origenesPermitidos.length > 0 ? origenesPermitidos.join("-") : "all";
   const cacheKey = `est_m3_${modo}_${anioNum}_${mesNum}_${idModalidad || "all"}_${idOrigen || "all"}_g_${grupoFiltro || "all"}_orig_${origKey}_${limitNum}_${pageNum}_${busqueda.toLowerCase()}`;
    const [modalidadesRows, origenesRows, datosEstadisticos] = await Promise.all([
      obtenerConCache("cat_modalidades_est", async () => {
        const [r] = await db.query("SELECT id, nombre FROM cat_modalidad ORDER BY nombre ASC");
        return r;
      }),
      obtenerConCache(`cat_origenes_est_${origKey}`, async () => {
        if (origenesPermitidos.length > 0) {
          const [r] = await db.query(
            "SELECT id_origen, descripcion FROM origen WHERE id_origen IN (?) ORDER BY descripcion ASC",
            [origenesPermitidos]
          );
          return r;
        }
        const [r] = await db.query("SELECT id_origen, descripcion FROM origen ORDER BY descripcion ASC");
        return r;
      }),
      obtenerConCache(
        cacheKey,
        async () => {
          let whereClause = `WHERE ${campoFecha} >= ? AND ${campoFecha} < ?`;
          const queryParams = [fechaInicio, fechaFin];

          // Aplica siempre la restricción a los orígenes permitidos (1, 5, 6, 7, 11)
          if (origenesPermitidos.length > 0) {
            whereClause += ` AND o.id_origen IN (${origenesPermitidos.map(() => "?").join(",")})`;
            queryParams.push(...origenesPermitidos);
          }

          if (idModalidad && !Number.isNaN(idModalidad)) {
            whereClause += ` AND o.id_modalidad = ?`;
            queryParams.push(idModalidad);
          }
if (grupoFiltro) {
  whereClause += " AND o.grupo = ?";
  queryParams.push(grupoFiltro);
}
          if (idOrigen && !Number.isNaN(idOrigen)) {
            whereClause += ` AND o.id_origen = ?`;
            queryParams.push(idOrigen);
          }

          let searchClause = "";
          let searchParams = [];
          if (busqueda !== "") {
            searchClause = ` AND (p.nombres LIKE ? OR p.apellido_paterno LIKE ? OR p.apellido_materno LIKE ? OR CONCAT(p.apellido_paterno, ' ', p.apellido_materno, ', ', p.nombres) LIKE ?)`;
            const termino = `%${busqueda}%`;
            searchParams = [termino, termino, termino, termino];
          }

          const sqlDiarioTurnos = `
            SELECT 
              DAY(${campoFecha}) AS dia,
              o.turnr AS turno,
              COUNT(o.id_ocurrencia) AS total
            FROM ocurrencia_registro o
            ${searchClause ? "LEFT JOIN usuarios_sistema us ON o.id_usuario = us.id_usuario LEFT JOIN persona p ON us.id_persona = p.id_persona" : ""}
            ${whereClause} ${searchClause} AND o.turnr IN ('M', 'T', 'N')
            GROUP BY DAY(${campoFecha}), o.turnr
            ORDER BY dia ASC, FIELD(o.turnr, 'M', 'T', 'N')
          `;

          const sqlPaginarUsuarios = `
            SELECT us.id_usuario, COUNT(o.id_ocurrencia) AS total_ocurrencias
            FROM ocurrencia_registro o
            JOIN usuarios_sistema us ON o.id_usuario = us.id_usuario
            JOIN persona p ON us.id_persona = p.id_persona
            ${whereClause} ${searchClause}
            GROUP BY us.id_usuario
            ORDER BY total_ocurrencias DESC, us.id_usuario ASC
            LIMIT ? OFFSET ?
          `;

          const sqlTotalUsuarios = `
            SELECT COUNT(DISTINCT o.id_usuario) AS total_usuarios
            FROM ocurrencia_registro o
            JOIN usuarios_sistema us ON o.id_usuario = us.id_usuario
            JOIN persona p ON us.id_persona = p.id_persona
            ${whereClause} ${searchClause}
          `;

          const sqlTotalesMes = `
            SELECT 
              COUNT(o.id_ocurrencia) AS total_mes,
              SUM(CASE WHEN o.turnr = 'M' THEN 1 ELSE 0 END) AS total_mañana,
              SUM(CASE WHEN o.turnr = 'T' THEN 1 ELSE 0 END) AS total_tarde,
              SUM(CASE WHEN o.turnr = 'N' THEN 1 ELSE 0 END) AS total_noche
            FROM ocurrencia_registro o
            ${searchClause ? "LEFT JOIN usuarios_sistema us ON o.id_usuario = us.id_usuario JOIN persona p ON us.id_persona = p.id_persona" : ""}
            ${whereClause} ${searchClause}
          `;

          const allParams = [...queryParams, ...searchParams];

          const [[paginatedUsersRows], [totalUsersRows], [diarioRows], [totalesRows]] =
            await Promise.all([
              db.query(sqlPaginarUsuarios, [...allParams, limitNum, offsetNum]),
              db.query(sqlTotalUsuarios, allParams),
              db.query(sqlDiarioTurnos, allParams),
              db.query(sqlTotalesMes, allParams),
            ]);

          const userIds = paginatedUsersRows.map((row) => row.id_usuario);
          let matrizRows = [];

          if (userIds.length > 0) {
            const placeholders = userIds.map(() => "?").join(",");
            const sqlMatrizUsuarios = `
              SELECT 
                COALESCE(CONCAT(p.apellido_paterno, ' ', p.apellido_materno, ', ', p.nombres), 'Sin asignar') AS usuario,
                DAY(${campoFecha}) AS dia,
                o.turnr AS turno,
                o.id_modalidad,
                COALESCE(m.nombre, 'SIN MODALIDAD') AS nombre_modalidad,
                COUNT(o.id_ocurrencia) AS total
              FROM ocurrencia_registro o
              LEFT JOIN usuarios_sistema us ON o.id_usuario = us.id_usuario
              LEFT JOIN persona p ON us.id_persona = p.id_persona
              LEFT JOIN cat_modalidad m ON o.id_modalidad = m.id
              ${whereClause} AND o.id_usuario IN (${placeholders})
              GROUP BY us.id_usuario, p.apellido_paterno, p.apellido_materno, p.nombres, DAY(${campoFecha}), o.turnr, o.id_modalidad, m.nombre
              ORDER BY usuario ASC
            `;
            const [rows] = await db.query(sqlMatrizUsuarios, [...queryParams, ...userIds]);
            matrizRows = rows;
          }

          return {
            evolucion_diaria_turnos: diarioRows,
            matriz_usuarios: matrizRows,
            total_usuarios_count: totalUsersRows[0]?.total_usuarios || 0,
            totales_mes: totalesRows[0] || {
              total_mes: 0,
              total_mañana: 0,
              total_tarde: 0,
              total_noche: 0,
            },
          };
        },
        60 * 1000
      ),
    ]);

    return res.json({
      success: true,
      modo_usado: modo,
      campo_fecha_usado: campoFecha,
      ...datosEstadisticos,
      modalidades_catalogo: modalidadesRows,
      origenes_catalogo: origenesRows,
    });
  } catch (error) {
    console.error("ERROR EN /ocurrencias/estadisticas-mensuales3:", error);
    return res.status(500).json({ success: false, error: "Error interno al cargar estadísticas." });
  }
});

app.get("/ocurrencias/estadisticas-mensualespara", async (req, res) => {
  try {
    const { fechaHora } = obtenerFechaHoraPeru();
    const [anioActualStr, mesActualStr] = fechaHora.split(" ")[0].split("-");

    const mesNum = Math.min(Math.max(1, parseInt(req.query.mes, 10) || Number(mesActualStr)), 12);
    const anioNum = Math.min(Math.max(2020, parseInt(req.query.anio, 10) || Number(anioActualStr)), 2100);

    const idModalidad = req.query.id_modalidad ? parseInt(req.query.id_modalidad, 10) : null;
    const idOrigen = req.query.id_origen ? parseInt(req.query.id_origen, 10) : null;
    const modo = req.query.modo === "normal" ? "normal" : "turnos";
    const busqueda = String(req.query.busqueda || "").trim();

    const limitNum = Math.min(Math.max(1, parseInt(req.query.limit, 10) || 10), 500);
    const pageNum = Math.max(1, parseInt(req.query.page, 10) || 1);
    const offsetNum = (pageNum - 1) * limitNum;

    const campoFecha = modo === "normal" ? "o.fecha_evento" : "o.fechar";

    // Rango indexable (>= inicio de mes y < mes siguiente)
    const fechaInicio = `${anioNum}-${String(mesNum).padStart(2, "0")}-01`;
    const nextMes = mesNum === 12 ? 1 : mesNum + 1;
    const nextAnio = mesNum === 12 ? anioNum + 1 : anioNum;
    const fechaFin = `${nextAnio}-${String(nextMes).padStart(2, "0")}-01`;

    const cacheKey = `est_para_${modo}_${anioNum}_${mesNum}_${idModalidad || "all"}_${idOrigen || "all"}_${limitNum}_${pageNum}_${busqueda.toLowerCase()}`;

    const [modalidadesRows, origenesRows, datosEstadisticos] = await Promise.all([
      obtenerConCache("cat_modalidades_est", async () => {
        const [r] = await db.query("SELECT id, nombre FROM cat_modalidad ORDER BY nombre ASC");
        return r;
      }),
      obtenerConCache("cat_origenes_est", async () => {
        const [r] = await db.query("SELECT id_origen, descripcion FROM origen ORDER BY descripcion ASC");
        return r;
      }),
      obtenerConCache(
        cacheKey,
        async () => {
          let whereClause = `WHERE ${campoFecha} >= ? AND ${campoFecha} < ?`;
          const queryParams = [fechaInicio, fechaFin];

          if (idModalidad && !Number.isNaN(idModalidad)) {
            whereClause += " AND o.id_modalidad = ?";
            queryParams.push(idModalidad);
          }

          if (idOrigen && !Number.isNaN(idOrigen)) {
            whereClause += " AND o.id_origen = ?";
            queryParams.push(idOrigen);
          }

          let searchClause = "";
          let searchParams = [];
          if (busqueda !== "") {
            searchClause =
              " AND (p.nombres LIKE ? OR p.apellido_paterno LIKE ? OR p.apellido_materno LIKE ? OR CONCAT(p.apellido_paterno, ' ', p.apellido_materno, ', ', p.nombres) LIKE ?)";
            const termino = `%${busqueda}%`;
            searchParams = [termino, termino, termino, termino];
          }

          const allParams = [...queryParams, ...searchParams];

          const sqlDiarioTurnos = `
            SELECT 
              DAY(${campoFecha}) AS dia,
              o.turnr AS turno,
              COUNT(o.id_ocurrencia) AS total
            FROM ocurrencia_registro o
            ${searchClause ? "LEFT JOIN usuarios_sistema us ON o.id_usuario = us.id_usuario LEFT JOIN persona p ON us.id_persona = p.id_persona" : ""}
            ${whereClause} ${searchClause} AND o.turnr IN ('M', 'T', 'N')
            GROUP BY DAY(${campoFecha}), o.turnr
            ORDER BY dia ASC, FIELD(o.turnr, 'M', 'T', 'N')
          `;

          const sqlPaginarUsuarios = `
            SELECT us.id_usuario, COUNT(o.id_ocurrencia) AS total_ocurrencias
            FROM ocurrencia_registro o
            JOIN usuarios_sistema us ON o.id_usuario = us.id_usuario
            JOIN persona p ON us.id_persona = p.id_persona
            ${whereClause} ${searchClause}
            GROUP BY us.id_usuario
            ORDER BY total_ocurrencias DESC, us.id_usuario ASC
            LIMIT ? OFFSET ?
          `;

          const sqlTotalUsuarios = `
            SELECT COUNT(DISTINCT o.id_usuario) AS total_usuarios
            FROM ocurrencia_registro o
            JOIN usuarios_sistema us ON o.id_usuario = us.id_usuario
            JOIN persona p ON us.id_persona = p.id_persona
            ${whereClause} ${searchClause}
          `;

          const sqlTotalesMes = `
            SELECT 
              COUNT(o.id_ocurrencia) AS total_mes,
              SUM(CASE WHEN o.turnr = 'M' THEN 1 ELSE 0 END) AS total_mañana,
              SUM(CASE WHEN o.turnr = 'T' THEN 1 ELSE 0 END) AS total_tarde,
              SUM(CASE WHEN o.turnr = 'N' THEN 1 ELSE 0 END) AS total_noche,
              SUM(COALESCE(di.por_orden_central, 0)) AS sum_por_orden_central,
              SUM(COALESCE(di.control_fv_sv, 0)) AS sum_control_fv_sv,
              SUM(COALESCE(di.inyectable, 0)) AS sum_inyectable,
              SUM(COALESCE(di.curacion_topica, 0)) AS sum_curacion_topica,
              SUM(COALESCE(di.traslado_urgencia, 0)) AS sum_traslado_urgencia,
              SUM(COALESCE(di.pertenece_muni, 0)) AS sum_pertenece_muni
            FROM ocurrencia_registro o
            ${searchClause ? "LEFT JOIN usuarios_sistema us ON o.id_usuario = us.id_usuario JOIN persona p ON us.id_persona = p.id_persona" : ""}
            LEFT JOIN detalle_datos_importantes_ocurrencia di ON o.id_ocurrencia = di.id_ocurrencia
            ${whereClause} ${searchClause}
          `;

          const [[paginatedUsersRows], [totalUsersRows], [diarioRows], [totalesRows]] =
            await Promise.all([
              db.query(sqlPaginarUsuarios, [...allParams, limitNum, offsetNum]),
              db.query(sqlTotalUsuarios, allParams),
              db.query(sqlDiarioTurnos, allParams),
              db.query(sqlTotalesMes, allParams),
            ]);

          const userIds = paginatedUsersRows.map((row) => row.id_usuario);
          let matrizRows = [];

          if (userIds.length > 0) {
            const placeholders = userIds.map(() => "?").join(",");
            const sqlMatrizUsuarios = `
              SELECT 
                COALESCE(CONCAT(p.apellido_paterno, ' ', p.apellido_materno, ', ', p.nombres), 'Sin asignar') AS usuario,
                DAY(${campoFecha}) AS dia,
                o.turnr AS turno,
                o.id_modalidad,
                COALESCE(m.nombre, 'SIN MODALIDAD') AS nombre_modalidad,
                COALESCE(ori.descripcion, 'SIN ORIGEN') AS origen_descripcion,
                COUNT(o.id_ocurrencia) AS total
              FROM ocurrencia_registro o
              LEFT JOIN origen ori ON o.id_origen = ori.id_origen
              LEFT JOIN usuarios_sistema us ON o.id_usuario = us.id_usuario
              LEFT JOIN persona p ON us.id_persona = p.id_persona
              LEFT JOIN cat_modalidad m ON o.id_modalidad = m.id
              ${whereClause} AND o.id_usuario IN (${placeholders})
              GROUP BY us.id_usuario, p.apellido_paterno, p.apellido_materno, p.nombres, DAY(${campoFecha}), o.turnr, o.id_modalidad, m.nombre, ori.descripcion
              ORDER BY usuario ASC
            `;
            const [rows] = await db.query(sqlMatrizUsuarios, [...queryParams, ...userIds]);
            matrizRows = rows;
          }

          return {
            evolucion_diaria_turnos: diarioRows,
            matriz_usuarios: matrizRows,
            total_usuarios_count: totalUsersRows[0]?.total_usuarios || 0,
            totales_mes: totalesRows[0] || {
              total_mes: 0,
              total_mañana: 0,
              total_tarde: 0,
              total_noche: 0,
              sum_por_orden_central: 0,
              sum_control_fv_sv: 0,
              sum_inyectable: 0,
              sum_curacion_topica: 0,
              sum_traslado_urgencia: 0,
              sum_pertenece_muni: 0,
            },
          };
        },
        60 * 1000
      ),
    ]);

    return res.json({
      success: true,
      modo_usado: modo,
      campo_fecha_usado: campoFecha,
      ...datosEstadisticos,
      modalidades_catalogo: modalidadesRows,
      origenes_catalogo: origenesRows,
    });
  } catch (error) {
    console.error("ERROR EN /ocurrencias/estadisticas-mensualespara:", error);
    return res.status(500).json({ success: false, error: "Error interno al cargar estadísticas." });
  }
});

app.get("/ocurrencias/estadisticas-mensuales1", async (req, res) => {
  let connection;
  try {
    connection = await db.getConnection();

    // Capturar mes, año y filtros opcionales enviados desde la app
    const mes = req.query.mes || new Date().getMonth() + 1;
    const anio = req.query.anio || new Date().getFullYear();
    const idModalidad = req.query.id_modalidad; // Opcional
    const origen = req.query.origen; // Opcional (ej. tipo de patrullaje si aplica en tu BD)

    // Construir filtros dinámicos
    let whereClause = `WHERE MONTH(o.fecha_reporte) = ? AND YEAR(o.fecha_reporte) = ?`;
    let queryParams = [mes, anio];

    if (idModalidad) {
      whereClause += ` AND o.id_modalidad = ?`;
      queryParams.push(idModalidad);
    }

    if (origen) {
      whereClause += ` AND o.origen = ?`; // Ajusta el campo según tu tabla si existe
      queryParams.push(origen);
    }

    // Consulta para el gráfico diario
    const sqlDiario = `
      SELECT 
        DATE(o.fecha_reporte) AS fecha,
        DAY(o.fecha_reporte) AS dia,
        COUNT(o.id_ocurrencia) AS total
      FROM ocurrencia_registro o
      ${whereClause}
      GROUP BY DATE(o.fecha_reporte), DAY(o.fecha_reporte)
      ORDER BY fecha ASC;
    `;

    // Consulta desglosada por usuario y día para la matriz
    const sqlMatrizUsuarios = `
      SELECT 
        COALESCE(CONCAT(p.apellido_paterno, ' ', p.apellido_materno, ', ', p.nombres), 'Sin asignar') AS usuario,
        DAY(o.fecha_reporte) AS dia,
        COUNT(o.id_ocurrencia) AS total
      FROM ocurrencia_registro o
      LEFT JOIN usuarios_sistema us ON o.id_usuario = us.id_usuario 
      LEFT JOIN persona p ON us.id_persona = p.id_persona
      ${whereClause}
      GROUP BY us.id_usuario, p.apellido_paterno, p.apellido_materno, p.nombres, DAY(o.fecha_reporte)
      ORDER BY total DESC;
    `;

    // Obtener catálogo de modalidades para los filtros del frontend
    const [modalidadesRows] = await connection.query(`SELECT id, nombre FROM cat_modalidad ORDER BY nombre ASC`);
    
    const [diarioRows] = await connection.query(sqlDiario, queryParams);
    const [matrizRows] = await connection.query(sqlMatrizUsuarios, queryParams);

    res.json({
      success: true,
      evolucion_diaria: diarioRows,
      matriz_usuarios: matrizRows,
      modalidades_catalogo: modalidadesRows,
    });
  } catch (error) {
    console.error("ERROR EN /ocurrencias/estadisticas-mensuales:", error);
    res.status(500).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});

// Endpoint para el Contador 1: El Total Total Total del Periodo (Ej. 6k)
// Endpoint exclusivo para el Contador 1 (Total absoluto del turno, libre de filtros de usuario/origen)
app.get("/ocurrencias/total-turno", async (req, res) => {
  let connection;
  try {
    connection = await db.getConnection();
    
    // Obtenemos la hora actual exacta de Perú desde Node.js
    const formatoPeru = new Date().toLocaleString("en-US", { timeZone: "America/Lima", hour12: false });
    const fechaPeruObj = new Date(formatoPeru);
    const horaActual = fechaPeruObj.getHours();
    const minutoActual = fechaPeruObj.getMinutes();
    const tiempoMinutos = horaActual * 60 + minutoActual;

    let filtroTiempo = "";

    if (tiempoMinutos >= 430 && tiempoMinutos < 900) {
      filtroTiempo = `WHERE o.fecha_evento = CURDATE() AND o.hora_repliegue >= '07:00:00' AND o.hora_repliegue < '15:00:00'`;
    } else if (tiempoMinutos >= 900 && tiempoMinutos < 1320) {
      filtroTiempo = `WHERE o.fecha_evento = CURDATE() AND o.hora_repliegue >= '15:00:00' AND o.hora_repliegue < '22:00:00'`;
    } else {
      filtroTiempo = `
        WHERE TIMESTAMP(o.fecha_evento, o.hora_repliegue) >= TIMESTAMP(CURDATE() - INTERVAL 1 DAY, '22:00:00')
          AND TIMESTAMP(o.fecha_evento, o.hora_repliegue) < TIMESTAMP(CURDATE(), '07:00:00')
      `;
    }

    // Usamos UTC_TIMESTAMP con conversión a Perú en lugar de NOW()
    filtroTiempo += ` AND TIMESTAMP(o.fecha_evento, o.hora_repliegue) <= CONVERT_TZ(UTC_TIMESTAMP(), '+00:00', '-05:00')`;

    const sqlTotal = `SELECT COUNT(o.id_ocurrencia) AS total FROM ocurrencia_registro o ${filtroTiempo}`;
    
    const [rows] = await connection.query(sqlTotal);
    res.json({ success: true, total: rows[0]?.total || 0 });
  } catch (error) {
    res.status(500).json({ success: false, error: error.message });
  } finally {
    if (connection) connection.release();
  }
});
app.get("/mapa-completoseg", async (req, res) => {
  try {
    // 1. Obtener los polígonos de la PNP
    const queryPoligonos = `
      SELECT 
        nombre_cuadrante as nombre, 
        ST_AsGeoJSON(ST_Simplify(area_poligono, 0.0001)) as geometria, 
        'pnp' as fuente 
      FROM pnp_poligono_gis
    `;
    const [poligonos] = await db.query(queryPoligonos);

    // 2. Obtener los lugares usando tu consulta exacta, renombrando codigo_cuadrante como id_pnp_cuadrante
    const queryPuntos = `
      SELECT 
        l.id_lugar AS id, 
        l.nombre_lugar, 
        l.direccion, 
        l.latitud, 
        l.longitud, 
        pnc.codigo_cuadrante AS id_pnp_cuadrante, -- <-- AQUÍ ESTÁ EL CAMBIO CLAVE
        tl.nombre_tipo AS tipo_lugar
      FROM lugar l
      INNER JOIN tipos_lugar tl ON tl.id_tipo = l.id_tipo_lugar 
      INNER JOIN pnp_cuadrante AS pnc ON pnc.id_pnp_cuadrante = l.id_pnp_cuadrante
      WHERE l.estado = 1 
        AND l.latitud IS NOT NULL 
        AND l.longitud IS NOT NULL 
        AND l.id_tipo_lugar IN (1, 2, 3);
    `;
    const [puntos] = await db.query(queryPuntos);

    // Parsear geometrías de polígonos
    const poligonosParseados = poligonos.map((fila) => ({
      ...fila,
      geometria: typeof fila.geometria === "string" ? JSON.parse(fila.geometria) : fila.geometria,
    }));

    res.json({
      poligonos: poligonosParseados,
      puntos: puntos
    });

  } catch (error) {
    console.error("Error en /mapa-completo:", error);
    res.status(500).json({ error: error.message });
  }
});

// GET /ocurrencias/matriz-unidades-dia?fecha=YYYY-MM-DD
app.get("/ocurrencias/matriz-unidades-dia", async (req, res) => {
  try {
    const fechaParam =
      typeof req.query.fecha === "string" ? req.query.fecha.trim() : "";
    const fecha = /^\d{4}-\d{2}-\d{2}$/.test(fechaParam)
      ? fechaParam
      : obtenerFechaHoraPeru().fecha;

    const matrizCacheKey = `matriz139_v${ocurrenciasCacheVersion}_${fecha}`;

    const [matrizRows, flotaTipoRows] = await Promise.all([
      obtenerConCache(
        matrizCacheKey,
        async () => {
          // Rango indexable (funciona tanto si fecha_evento es DATE como DATETIME)
          const sqlMatrizUnidades = `
            SELECT
              o.id_ocurrencia,
              o.fecha_evento AS fecha_registro,
              o.turno AS turno,
              COALESCE(NULLIF(TRIM(o.sector_asignado), ''), 'SIN SECTOR') AS sector_asignado,
              COALESCE(o.id_origen, 0) AS id_origen,
              COALESCE(ori.descripcion, 'SIN ORIGEN') AS origen_descripcion,
              COALESCE(tvh.id_tipo_vehiculo, 0) AS id_tipo_vehiculo,
              COALESCE(tvh.descripcion, 'SIN TIPO VEHÍCULO') AS tipo_vehiculo,
              COALESCE(tp.id_tipop, 0) AS id_tipop,
              COALESCE(tp.nombre, 'SIN PATRULLAJE') AS tipo_patrullaje,
              TRIM(
                CONCAT(
                  COALESCE(p.apellido_paterno, ''), ' ',
                  COALESCE(p.apellido_materno, ''),
                  CASE
                    WHEN p.nombres IS NOT NULL AND TRIM(p.nombres) != ''
                    THEN CONCAT(', ', TRIM(p.nombres))
                    ELSE ''
                  END
                )
              ) AS persona_registro,
              NULLIF(TRIM(l.nombre_lugar), '') AS direccion,
              NULLIF(TRIM(CAST(spf.numero_unidad AS CHAR)), '') AS numero_unidad,
              NULLIF(TRIM(spf.placa), '') AS placa
            FROM ocurrencia_registro o
            LEFT JOIN origen ori ON o.id_origen = ori.id_origen
            LEFT JOIN usuarios_sistema us ON o.id_usuario = us.id_usuario
            LEFT JOIN persona p ON us.id_persona = p.id_persona
            LEFT JOIN lugar l ON o.id_lugar = l.id_lugar
            LEFT JOIN ocurrencia_vehiculo_detalle ovd ON ovd.id_ocurrencia = o.id_ocurrencia
            LEFT JOIN sipcop_flota_municipal spf ON spf.id_unidad = ovd.id_unidad
            LEFT JOIN tipo_vehiculo tvh ON COALESCE(ovd.id_tipo_vehiculo, spf.id_tipo_vehiculo) = tvh.id_tipo_vehiculo
            LEFT JOIN tipo_patrullaje tp ON o.id_tipop = tp.id_tipop
            WHERE o.fecha_evento >= ?
              AND o.fecha_evento < DATE_ADD(?, INTERVAL 1 DAY)
              AND o.id_modalidad = 139
              AND o.turno IN ('M', 'T', 'N')
            GROUP BY
              o.id_ocurrencia, o.fecha_evento, o.turno, o.sector_asignado,
              o.id_origen, ori.descripcion, tvh.id_tipo_vehiculo, tvh.descripcion,
              tp.id_tipop, tp.nombre, p.apellido_paterno, p.apellido_materno,
              p.nombres, l.nombre_lugar, spf.numero_unidad, spf.placa
            ORDER BY o.id_ocurrencia ASC
          `;
          const [rows] = await db.query(sqlMatrizUnidades, [fecha, fecha]);
          return Array.isArray(rows) ? rows : [];
        },
        20 * 1000 // Caché 20s (invalidado al instante por ocurrenciasCacheVersion++)
      ),
      obtenerConCache(
        "cat_flota_por_tipo_matriz",
        async () => {
          const sqlFlotaPorTipo = `
            SELECT
              COALESCE(tvh.id_tipo_vehiculo, 0) AS id_tipo_vehiculo,
              COALESCE(tvh.descripcion, 'SIN TIPO VEHÍCULO') AS tipo_vehiculo,
              COUNT(spf.id_unidad) AS total_flota,
              GROUP_CONCAT(
                DISTINCT NULLIF(TRIM(CAST(spf.numero_unidad AS CHAR)), '')
                ORDER BY CAST(spf.numero_unidad AS UNSIGNED), spf.numero_unidad
                SEPARATOR ', '
              ) AS unidades_flota
            FROM sipcop_flota_municipal spf
            LEFT JOIN tipo_vehiculo tvh ON spf.id_tipo_vehiculo = tvh.id_tipo_vehiculo
            WHERE spf.estado = 1
            GROUP BY tvh.id_tipo_vehiculo, tvh.descripcion
            ORDER BY tvh.descripcion ASC
          `;
          const [rows] = await db.query(sqlFlotaPorTipo);
          return Array.isArray(rows) ? rows : [];
        },
        15 * 60 * 1000
      ),
    ]);

    return res.json({
      success: true,
      fecha,
      id_modalidad: 139,
      matriz_unidades: matrizRows,
      flota_por_tipo: flotaTipoRows,
    });
  } catch (error) {
    console.error("ERROR EN GET /ocurrencias/matriz-unidades-dia:", error);
    return res.status(500).json({
      success: false,
      error: "Error interno del servidor",
      matriz_unidades: [],
      flota_por_tipo: [],
    });
  }
});

// Caché en la memoria RAM del servidor para el mapa completo
let cacheMapaCompleto = {
    data: null,
    timestamp: 0
};
const CACHE_TTL_MAPA = 10 * 60 * 1000; // 10 minutos de caché

app.get("/mapa-completo", async (req, res) => {
  try {
    const respuestaFinal = await obtenerConCache(
      "mapa_completo_gis",
      async () => {
        const [[poligonos], [puntos], [camaras]] = await Promise.all([
          db.query(`
            SELECT nombre_cuadrante as nombre, ST_AsGeoJSON(ST_Simplify(area_poligono, 0.0001)) as geometria, 'pnp' as fuente 
            FROM pnp_poligono_gis
          `),
          db.query(`
            SELECT l.id_lugar AS id, l.nombre_lugar, l.direccion, l.latitud, l.longitud, 
                   pnc.codigo_cuadrante AS id_pnp_cuadrante, tl.nombre_tipo AS tipo_lugar
            FROM lugar l
            INNER JOIN tipos_lugar tl ON tl.id_tipo = l.id_tipo_lugar 
            INNER JOIN pnp_cuadrante AS pnc ON pnc.id_pnp_cuadrante = l.id_pnp_cuadrante
            WHERE l.estado = 1 AND l.latitud IS NOT NULL AND l.longitud IS NOT NULL AND l.id_tipo_lugar IN (1, 2, 3)
          `),
          db.query(`
            SELECT c.id_camara AS id, c.codigo_camara, c.nombre_camara, c.ubicacion_referencia AS direccion,
                   c.lat AS latitud, c.lon AS longitud, pnc.codigo_cuadrante AS id_pnp_cuadrante, c.proveedor,
                   'CÁMARA DE VIDEO' AS tipo_lugar
            FROM camara c
            LEFT JOIN pnp_cuadrante AS pnc ON pnc.id_pnp_cuadrante = c.id_pnp_cuadrante
            WHERE c.estado = 1 AND c.lat IS NOT NULL AND c.lon IS NOT NULL
          `),
        ]);

        const poligonosParseados = poligonos.map((fila) => ({
          ...fila,
          geometria: typeof fila.geometria === "string" ? JSON.parse(fila.geometria) : fila.geometria,
        }));

        const camarasFormateadas = camaras.map((c) => ({
          ...c,
          nombre_lugar: `Cámara: ${c.nombre_camara || c.codigo_camara} (${c.proveedor || "S/P"})`,
        }));

        return {
          poligonos: poligonosParseados,
          puntos: [...puntos, ...camarasFormateadas],
        };
      },
      10 * 60 * 1000
    );

    res.json(respuestaFinal);
  } catch (error) {
    console.error("Error en /mapa-completo:", error);
    res.status(500).json({ error: error.message });
  }
});

// Middleware global para devolver JSON limpio ante errores de Multer, JSON inválido o errores no controlados
app.use((err, req, res, next) => {
  if (err instanceof multer.MulterError) {
    if (err.code === "LIMIT_FILE_SIZE") {
      return res.status(413).json({
        success: false,
        message: "La imagen supera el límite máximo de 10 MB.",
      });
    }
    return res.status(400).json({ success: false, message: err.message });
  }

  if (err && err.type === "entity.too.large") {
    return res.status(413).json({
      success: false,
      message: "Los datos enviados superan el límite permitido.",
    });
  }

  if (err instanceof SyntaxError && err.status === 400 && "body" in err) {
    return res.status(400).json({
      success: false,
      message: "JSON malformado en la petición.",
    });
  }

  console.error("🔴 Error no controlado en Express:", err?.message || err);
  if (!res.headersSent) {
    return res.status(500).json({
      success: false,
      message: err?.message || "Error interno del servidor.",
    });
  }
});

// Evita que una promesa suelta sin catch tumbe silenciosamente Node sin dejar rastro en logs
process.on("unhandledRejection", (reason) => {
  console.error("🔴 Unhandled Rejection:", reason);
});



const PUERTO_APP = process.env.PORT || 3000;
app.listen(PUERTO_APP, () => {
  console.log(`🚀 Servidor ejecutándose en el puerto ${PUERTO_APP}`);
});