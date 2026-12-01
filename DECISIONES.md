# Decisiones

## Arquitectura

Todos los componentes corren como contenedores en una sola máquina virtual de AWS. El enunciado lo permite y el Schema Registry tiene que ser un contenedor de todos modos, porque la integración de PyFlink que se pudo verificar es con un registro compatible con Confluent y no con AWS Glue. Mezclar servicios administrados con contenedores agregaba trabajo de red y permisos sin una ganancia clara.

Se usa el Schema Registry de Confluent, que es el que espera el formato Avro de Flink; su licencia (Confluent Community License) es gratuita pero no es open source, y no se usa Confluent Cloud. La máquina es x86_64 porque PyFlink solo publica paquetes de Linux para esa arquitectura.

El costo de esta decisión es que todo vive en una sola máquina: si se cae, todo se detiene. Medí la capacidad con el generador real a 3.000 eventos por segundo durante 5 minutos, en una instancia de 4 vCPU y 16 GiB: el retraso se mantuvo acotado (máximo 1,9 segundos de carga), salieron los duplicados (1 %) y los tardíos (3 %) pedidos, la memoria quedó en un 21 % y la CPU en un nivel bajo, salvo dos picos breves de Kafka de hasta 2,3 de los 4 núcleos. Esa medición se hizo con un job de Flink simple, sin estado, así que es una línea base: la repito con el job real y con las cargas más exigentes que pide el reto, 3.000 eventos por segundo y los escenarios al 80 %.

Para controlar el gasto, agregué por iniciativa propia, y sin que la IA lo propusiera, un presupuesto mensual de 150 USD, por debajo del crédito de 160 USD, que cuenta el uso antes de créditos y avisa por correo al 50, 80 y 100 % del gasto real y al 100 % del pronóstico. Solo avisa: no apaga la instancia, porque eso tumbaría la plataforma.

## Duplicados

_Pendiente._

## Eventos tardíos

_Pendiente._

## Plan anterior del cliente

El evento no trae el plan anterior, así que Flink lo guarda en su estado, por cliente, y lo actualiza con cada evento. Para conocer el plan de los 100.000 clientes iniciales, el generador, que es el único componente que arma la lista, a partir de una semilla fija y con conteos exactos por país, plan y segmento, los publica en el tópico `customers_initial`, y Flink los consume para llenar su estado. Así existe una sola fuente de la verdad y no hay dos copias que puedan desalinearse, que es la razón de la primera propuesta que rechacé.

## Cambio de precio

_Pendiente._

## Propuestas de la IA que rechacé

1. **Calcular los 100.000 clientes iniciales con la misma función en el generador y en Flink.** La IA propuso que cada componente armara la lista con una semilla fija, para no guardar nada. La rechacé porque no hay una fuente única de la verdad: si el código de uno se desfasa o uno falla a mitad, los datos no cuadran. Un solo componente arma la lista y la publica en un tópico que Flink consume.
2. **Contar el evento tardío en la ventana de 10 segundos en la que llegó.** La IA propuso ventanas según la hora de llegada porque son más simples. Las rechacé porque las ventanas según la hora del evento reflejan cuándo ocurrió el movimiento y dan más poder analítico. Si llega un evento tardío, se corrige la ventana a la que pertenece.
3. **Evitar el desorden de eventos de un mismo cliente desde el generador.** La IA propuso que el generador no emitiera otro evento de un cliente mientras uno suyo estuviera retrasado. La rechacé porque en un sistema real el productor no controla qué eventos llegan tarde: esa opción esconde el problema en lugar de resolverlo.

## Producción en AWS y Confluent Cloud para 10 veces el volumen

En producción, Kafka pasaría a Amazon MSK y el job de Flink a Amazon Managed Service for Apache Flink, que ya trae los checkpoints y la recuperación automática. El costo mensual estimado se calcula al final.

## Ambigüedades del enunciado

- **Moneda de República Dominicana:** el enunciado indica USD, pero el resto de los países usa su moneda local y la tabla `fx_rates` guarda una tasa a USD por moneda. Los precios de República Dominicana se manejan en pesos dominicanos (DOP), para que la tasa de cambio tenga sentido.
- **Eventos tardíos frente a coherencia:** el enunciado pide eventos coherentes y que el 3 % llegue tarde. Un evento tardío no puede romper la coherencia de un cliente, así que Flink corrige los movimientos cuando llega.
- **MRR anterior del cliente:** es lo que el cliente venía pagando, no el precio actual del plan anterior.
- **Campos adicionales en los mensajes de salida:** `event_id`, `is_correction` y `processed_at` se agregan a `membership_events_enriched` y `mrr_movements`. El primero liga cada movimiento con su evento, el segundo marca los ajustes de eventos tardíos y el tercero permite medir la latencia de extremo a extremo.
- **Reactivación:** el enunciado no dice si un cliente que canceló puede volver a comprar. Por simplicidad, no hay reactivaciones: toda compra es un cliente nuevo y siempre produce un movimiento `new`.
- **Cambios de plan:** el enunciado no dice a qué plan puede pasar un cliente ni qué ocurre en los extremos. Por simplicidad, los planes se ordenan por precio (Emprendedor, Pyme, Pro y Plus) y un cambio mueve un solo escalón: nadie sube desde Plus ni baja desde Emprendedor. En una suscripción real un cliente puede saltar varios planes.
- **Escenarios al 80 %:** el enunciado pide que durante 60 segundos el 80 % de los eventos de México sean churn, pero también que nadie cancele dos veces. A partir de unos 2.300 eventos por segundo, los clientes de México se agotan antes de los 60 segundos: a 3.000 por segundo, en la simulación del generador, se agotan hacia el segundo 45. Decidí que el 80 % es un tope: cuando no quedan clientes elegibles en el país, el generador completa con el resto de la mezcla, sobre todo compras, que crean clientes nuevos, y el país se recupera después del escenario. Para que quien evalúe lo sepa sin ayuda, la interfaz muestra junto al botón los clientes activos del país y avisa cuando el escenario está limitado. La campaña de upgrades en Colombia no se limita, porque cada cliente puede subir hasta tres escalones.
- **Reiniciar y los precios:** el enunciado pide que todo vuelva al estado inicial exacto, así que Reiniciar también restaura los precios y las tasas de `plans` y `fx_rates`, no solo los clientes.
