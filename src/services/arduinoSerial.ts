import { supabase } from '@/lib/supabase'
import { useFloodStore } from '@/store/useFloodStore'

// Tipos para Web Serial API
interface SerialPort {
    readable: ReadableStream
    writable: WritableStream
    open(options: { baudRate: number }): Promise<void>
    close(): Promise<void>
}

interface Navigator {
    serial: {
        requestPort(): Promise<SerialPort>
        getPorts(): Promise<SerialPort[]>
    }
}

let port: SerialPort | null = null
let reader: ReadableStreamDefaultReader | null = null
let keepReading = false
let lastSaveTime = Date.now()
const SAVE_INTERVAL = 5 * 60 * 1000 // 5 minutos en milisegundos
let dataReceivedCount = 0 // Contador de datos recibidos

// Cargar configuración desde Supabase
async function loadSystemConfig() {
    try {
        console.log('🔧 Cargando configuración del sistema desde Supabase...')
        const { data, error } = await supabase
            .from('system_config')
            .select('*')
            .single()

        if (error) {
            console.error('❌ Error al cargar configuración:', error)
            console.log('⚠️ Usando configuración por defecto')
            return null
        }

        if (data) {
            const config = {
                sensorHeightAboveRiverbed: data.sensor_height_above_riverbed,
                dangerThreshold: data.danger_threshold,
                warningThreshold: data.warning_threshold,
            }

            // Actualizar el store con la configuración cargada
            useFloodStore.getState().setSystemConfig(config)
            console.log('✅ Configuración cargada:', config)
            return config
        }

        return null
    } catch (err) {
        console.error('❌ Error al cargar configuración:', err)
        return null
    }
}

// Calcular nivel de riesgo basado en la distancia
function calculateRiskLevel(distance: number, config: any): 'safe' | 'warning' | 'danger' {
    if (distance < config.dangerThreshold) {
        return 'danger'
    } else if (distance < config.warningThreshold) {
        return 'warning'
    } else {
        return 'safe'
    }
}

// Calcular profundidad del agua
function calculateDepth(distance: number, sensorHeight: number): number {
    return Math.max(0, sensorHeight - distance)
}

// Guardar lectura en Supabase (tabla de tiempo real)
async function saveSensorReading(distance: number, depth: number, riskLevel: string) {
    try {
        const { data: savedData, error: saveError } = await supabase
            .from('sensor_readings')
            .insert({
                distance,
                depth,
                risk_level: riskLevel,
                timestamp: new Date().toISOString(),
            })
            .select()
            .single()

        if (saveError) {
            console.error('❌ ERROR al guardar lectura en tiempo real:', saveError)
            console.error('   Código de error:', saveError.code)
            if (saveError.code === '42501') {
                console.error('   🔒 ERROR DE PERMISOS (RLS):')
                console.error('   Faltan políticas de INSERT en Supabase.')
                console.error('   📋 SOLUCIÓN: Ejecuta el archivo "agregar-politicas-rls.sql"')
                console.error('   📖 Lee: SOLUCION-ERROR-RLS.md para instrucciones completas')
            }
        } else {
            console.log(`   💾 Guardado en sensor_readings`)
            if (savedData?.id) {
                console.log(`   ✅ Lectura guardada en Supabase (ID: ${savedData.id})`)
            }
        }
    } catch (err) {
        console.error('Error al guardar en Supabase:', err)
    }
}

// Guardar registro histórico cada 5 minutos
async function saveHistoricalRecord(distance: number, depth: number, riskLevel: string) {
    try {
        const { error } = await supabase
            .from('historical_records')
            .insert({
                distance,
                depth,
                risk_level: riskLevel,
                timestamp: new Date().toISOString(),
            })

        if (error) {
            console.error('Error al guardar registro histórico:', error)
        } else {
            console.log('✅ Registro histórico guardado (cada 5 min)')
        }
    } catch (err) {
        console.error('Error al guardar histórico en Supabase:', err)
    }
}

// Procesar datos del Arduino
async function processArduinoData(line: string) {
    const { systemConfig, setCurrentData, setIsArduinoConnected } = useFloodStore.getState()

    // Log de línea recibida (sin procesar)
    console.log(`📥 Arduino dice: "${line.trim()}"`)

    // Intentar parsear la distancia
    const distance = parseFloat(line.trim())

    if (isNaN(distance)) {
        console.warn(`⚠️ No es un número válido: "${line.trim()}"`)
        return
    }

    if (distance < 0) {
        console.warn(`⚠️ Distancia negativa: ${distance} cm (ignorando lectura)`)
        return
    }

    if (distance === 0) {
        console.warn(`⚠️ ADVERTENCIA: Distancia = 0 cm`)
        console.warn(`   Posibles causas:`)
        console.warn(`   - Sensor HC-SR04 no conectado correctamente`)
        console.warn(`   - Objeto muy cerca del sensor (< 2 cm)`)
        console.warn(`   - Error en el código Arduino`)
        console.warn(`   Esta lectura SE GUARDARÁ en Supabase como 0 cm`)
    }

    // Incrementar contador
    dataReceivedCount++

    const depth = calculateDepth(distance, systemConfig.sensorHeightAboveRiverbed)
    const riskLevel = calculateRiskLevel(distance, systemConfig)

    const waterData = {
        distance,
        depth,
        riskLevel,
        timestamp: new Date(),
    }

    // Actualizar estado local
    setCurrentData(waterData)
    setIsArduinoConnected(true)

    // Log detallado
    console.log(`✅ Dato #${dataReceivedCount} procesado:`)
    console.log(`   📏 Distancia: ${distance.toFixed(2)} cm`)
    console.log(`   🌊 Profundidad: ${depth.toFixed(2)} cm`)
    console.log(`   ⚠️ Riesgo: ${riskLevel}`)

    // Guardar en Supabase (tiempo real)
    try {
        await saveSensorReading(distance, depth, riskLevel)
    } catch (err) {
        console.error(`   ❌ Error al guardar en sensor_readings:`, err)
    }

    // Verificar si deben guardarse datos históricos (cada 5 minutos)
    const now = Date.now()
    if (now - lastSaveTime >= SAVE_INTERVAL) {
        try {
            await saveHistoricalRecord(distance, depth, riskLevel)
            lastSaveTime = now
            console.log(`   📅 Guardado en historical_records (cada 5 min)`)
        } catch (err) {
            console.error(`   ❌ Error al guardar en historical_records:`, err)
        }
    }
}

// Leer datos del puerto serial
async function readSerialData() {
    if (!port || !port.readable) return

    try {
        reader = port.readable.getReader()
        const decoder = new TextDecoder()
        let buffer = ''

        while (keepReading) {
            const { value, done } = await reader.read()

            if (done) {
                console.log('Lectura del puerto serial finalizada')
                break
            }

            // Decodificar los bytes recibidos
            buffer += decoder.decode(value, { stream: true })

            // Procesar líneas completas
            const lines = buffer.split('\n')
            buffer = lines.pop() || '' // Guardar línea incompleta

            for (const line of lines) {
                if (line.trim()) {
                    await processArduinoData(line)
                }
            }
        }
    } catch (error) {
        console.error('Error al leer del puerto serial:', error)
        useFloodStore.getState().setIsArduinoConnected(false)
    } finally {
        if (reader) {
            reader.releaseLock()
            reader = null
        }
    }
}

// Conectar al Arduino
export async function connectArduino(): Promise<{ success: boolean; message: string }> {
    try {
        console.log('🔌 Iniciando conexión con Arduino...')

        // Verificar si el navegador soporta Web Serial API
        if (!('serial' in navigator)) {
            console.error('❌ Navegador no compatible')
            return {
                success: false,
                message: 'Tu navegador no soporta Web Serial API. Usa Chrome, Edge o Opera.',
            }
        }

        // Verificar credenciales de Supabase
        console.log('🔑 Verificando conexión a Supabase...')
        const { error: testError } = await supabase
            .from('system_config')
            .select('id')
            .limit(1)

        if (testError) {
            console.error('❌ Error de conexión a Supabase:', testError)
            return {
                success: false,
                message: `Error de Supabase: ${testError.message}. Verifica tus credenciales en .env`,
            }
        }
        console.log('✅ Supabase conectado correctamente')

        // Cargar configuración del sistema desde Supabase
        await loadSystemConfig()

        // Solicitar acceso al puerto serial
        console.log('📱 Solicitando permiso para acceder al puerto serial...')
        const nav = navigator as any as Navigator
        port = await nav.serial.requestPort()

        if (!port) {
            console.error('❌ No se seleccionó ningún puerto')
            return {
                success: false,
                message: 'No se seleccionó ningún puerto serial',
            }
        }

        // Abrir el puerto con el baud rate configurado
        console.log('🔓 Abriendo puerto serial (9600 baud)...')
        await port.open({ baudRate: 9600 })

        console.log('✅ Puerto serial abierto exitosamente')

        // Iniciar lectura de datos
        keepReading = true
        lastSaveTime = Date.now()
        dataReceivedCount = 0

        console.log('👂 Escuchando datos del Arduino...')
        readSerialData()

        // Marcar como conectado en el store
        useFloodStore.getState().setIsArduinoConnected(true)

        return {
            success: true,
            message: 'Arduino conectado exitosamente. Esperando datos...',
        }
    } catch (error: any) {
        console.error('❌ Error al conectar Arduino:', error)

        // Limpiar en caso de error
        if (port) {
            try {
                await port.close()
            } catch (e) {
                // Ignorar errores al cerrar
            }
            port = null
        }

        useFloodStore.getState().setIsArduinoConnected(false)

        return {
            success: false,
            message: error.message || 'Error al conectar con el Arduino',
        }
    }
}

// Desconectar del Arduino
export async function disconnectArduino(): Promise<void> {
    keepReading = false

    if (reader) {
        try {
            await reader.cancel()
            reader.releaseLock()
        } catch (error) {
            console.error('Error al cancelar lectura:', error)
        }
        reader = null
    }

    if (port) {
        try {
            await port.close()
            console.log('✅ Puerto serial cerrado')
        } catch (error) {
            console.error('Error al cerrar puerto:', error)
        }
        port = null
    }

    useFloodStore.getState().setIsArduinoConnected(false)
}

// Verificar si está conectado
export function isArduinoConnected(): boolean {
    return port !== null && keepReading
}

// Obtener puertos disponibles (requiere permisos previos)
export async function getAvailablePorts(): Promise<any[]> {
    try {
        if (!('serial' in navigator)) {
            return []
        }

        const nav = navigator as any as Navigator
        const ports = await nav.serial.getPorts()
        return ports
    } catch (error) {
        console.error('Error al obtener puertos:', error)
        return []
    }
}
