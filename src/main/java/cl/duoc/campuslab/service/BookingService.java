
package cl.duoc.campuslab.service;

import cl.duoc.campuslab.messaging.dto.BookingEventMessage;
import cl.duoc.campuslab.messaging.kafka.BookingKafkaEvent;
import cl.duoc.campuslab.messaging.kafka.BookingKafkaProducer;
import cl.duoc.campuslab.messaging.kafka.OccupancyKafkaEvent;
import cl.duoc.campuslab.messaging.kafka.OccupancyKafkaProducer;
import cl.duoc.campuslab.messaging.producer.BookingMessageProducer;
import cl.duoc.campuslab.model.Booking;
import cl.duoc.campuslab.model.BookingStatus;
import cl.duoc.campuslab.repository.BookingRepository;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

@Service
public class BookingService {

    private static final Logger log =
            LoggerFactory.getLogger(BookingService.class);

    private final BookingRepository bookingRepository;
    private final BookingMessageProducer bookingMessageProducer;
    private final ObjectProvider<BookingKafkaProducer> kafkaProducerProvider;
    private final ObjectProvider<OccupancyKafkaProducer> occupancyProducerProvider;

    // Comunicacion con el microservicio Catalogo
    private final CatalogClient catalogClient;

    public BookingService(
            BookingRepository bookingRepository,
            BookingMessageProducer bookingMessageProducer,
            ObjectProvider<BookingKafkaProducer> kafkaProducerProvider,
            ObjectProvider<OccupancyKafkaProducer> occupancyProducerProvider,
            CatalogClient catalogClient) {

        this.bookingRepository = bookingRepository;
        this.bookingMessageProducer = bookingMessageProducer;
        this.kafkaProducerProvider = kafkaProducerProvider;
        this.occupancyProducerProvider = occupancyProducerProvider;
        this.catalogClient = catalogClient;
    }

    // ============================================
    // 1. CREAR RESERVA
    // ============================================

    public Booking createBooking(Booking booking) {

        if (booking.getQuantity() == null ||
                booking.getQuantity() < 1) {

            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "La cantidad debe ser mayor o igual a 1"
            );
        }

        booking.setStatus(BookingStatus.SOLICITADA);
        booking.setBookingDate(LocalDateTime.now());

        Booking savedBooking = bookingRepository.save(booking);

        BookingEventMessage message = createEventMessage(
                savedBooking,
                "BOOKING_CREATED",
                "Reserva creada correctamente"
        );

        bookingMessageProducer.sendEmailMessage(message);

        publishKafkaEvent(
                savedBooking,
                "BOOKING_CREATED"
        );

        return savedBooking;
    }

    // ============================================
    // 2. CONSULTAR RESERVA POR ID
    // ============================================

    public Booking getBookingById(Long id) {

        return bookingRepository.findById(id)
                .orElseThrow(() ->
                        new ResponseStatusException(
                                HttpStatus.NOT_FOUND,
                                "Reserva no encontrada"
                        )
                );
    }

    // ============================================
    // 3. ACTUALIZAR ESTADO DE RESERVA
    // ============================================

    @org.springframework.transaction.annotation.Transactional
    public Booking updateStatus(
            Long id,
            BookingStatus newStatus) {

        Booking booking = getBookingById(id);

        if (newStatus == null) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "Debe informar un estado valido"
            );
        }

        BookingStatus previousStatus = booking.getStatus();

        validateStatusTransition(
                previousStatus,
                newStatus
        );

        // Reservar stock antes de confirmar aprobacion.
        boolean stockReservado = false;

        if (newStatus == BookingStatus.APROBADA) {

            validarDatosCatalogo(booking);

            catalogClient.reservarStock(
                    booking.getId(),
                    booking.getResourceId(),
                    booking.getQuantity()
            );

            stockReservado = true;
        }

        Booking savedBooking;

        try {
            booking.setStatus(newStatus);

            savedBooking = bookingRepository.save(booking);

        } catch (RuntimeException exception) {

            booking.setStatus(previousStatus);

            // Compensacion basica si el guardado falla.
            if (stockReservado) {
                try {
                    catalogClient.liberarStock(
                            booking.getId(),
                            booking.getResourceId()
                    );
                } catch (RuntimeException compensationError) {

                    log.error(
                            "Compensacion fallida para reserva {}",
                            booking.getId(),
                            compensationError
                    );

                    exception.addSuppressed(compensationError);
                }
            }

            throw exception;
        }

        // Liberar stock al cancelar una reserva aprobada
        // o al devolver un recurso en uso.
        boolean cancelarConStock =
                newStatus == BookingStatus.CANCELADA &&
                        previousStatus != BookingStatus.SOLICITADA;

        boolean devolverRecurso =
                newStatus == BookingStatus.DEVUELTA;

        if (cancelarConStock || devolverRecurso) {

            catalogClient.liberarStock(
                    savedBooking.getId(),
                    savedBooking.getResourceId()
            );
        }

        // Mantener notificaciones RabbitMQ.
        publishStatusEvent(savedBooking);

        // Mantener auditoria y reportes Kafka.
        publishKafkaEvent(
                savedBooking,
                "BOOKING_STATUS_CHANGED"
        );

        // Cambios de ocupacion.
        if (newStatus == BookingStatus.EN_USO) {

            publishOccupancyEvent(
                    savedBooking,
                    "OCCUPANCY_STARTED"
            );

        } else if (newStatus == BookingStatus.DEVUELTA) {

            publishOccupancyEvent(
                    savedBooking,
                    "OCCUPANCY_ENDED"
            );
        }

        return savedBooking;
    }

    // ============================================
    // 4. VALIDAR DATOS PARA CATALOGO
    // ============================================

    private void validarDatosCatalogo(Booking booking) {

        if (booking.getId() == null) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "La reserva debe tener un ID"
            );
        }

        if (booking.getResourceId() == null ||
                booking.getResourceId().isBlank()) {

            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "La reserva debe indicar un recurso"
            );
        }

        if (booking.getQuantity() == null ||
                booking.getQuantity() < 1) {

            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "Cantidad de reserva invalida"
            );
        }
    }

    // ============================================
    // 5. LISTAR RESERVAS
    // ============================================

    public List<Booking> getAllBookings(
            BookingStatus status) {

        if (status != null) {
            return bookingRepository.findByStatus(status);
        }

        return bookingRepository.findAll();
    }

    // ============================================
    // 6. PUBLICAR EVENTOS RABBITMQ
    // ============================================

    private void publishStatusEvent(Booking booking) {

        BookingEventMessage message = createEventMessage(
                booking,
                "BOOKING_STATUS_CHANGED",
                "La reserva cambio al estado "
                        + booking.getStatus().name()
        );

        switch (booking.getStatus()) {

            case APROBADA -> {
                bookingMessageProducer.sendEmailMessage(message);
                bookingMessageProducer.sendPrepMessage(message);
            }

            case EN_PREPARACION -> {
                bookingMessageProducer.sendPrepMessage(message);
            }

            case DEVUELTA -> {
                bookingMessageProducer.sendEmailMessage(message);
                bookingMessageProducer.sendVoucherMessage(message);
            }

            case CANCELADA -> {
                bookingMessageProducer.sendEmailMessage(message);
            }

            default -> {
                // Otros estados sin mensajes RabbitMQ.
            }
        }
    }

    // ============================================
    // 7. CREAR MENSAJE RABBITMQ
    // ============================================

    private BookingEventMessage createEventMessage(
            Booking booking,
            String type,
            String message) {

        String eventId = UUID.randomUUID().toString();
        String traceId = UUID.randomUUID().toString();

        String correlationId = "booking-" + booking.getId();

        return new BookingEventMessage(
                booking.getId(),
                booking.getStatus().name(),
                type,
                message,
                eventId,
                traceId,
                correlationId,
                LocalDateTime.now()
        );
    }

    // ============================================
    // 8. PUBLICAR EVENTOS DE RESERVAS EN KAFKA
    // ============================================

    private void publishKafkaEvent(
            Booking booking,
            String eventType) {

        BookingKafkaProducer producer =
                kafkaProducerProvider.getIfAvailable();

        if (producer == null) {

            log.debug(
                    "Kafka desactivado. No se publica evento para reserva {}",
                    booking.getId()
            );

            return;
        }

        BookingKafkaEvent event = new BookingKafkaEvent(
                UUID.randomUUID().toString(),
                eventType,
                booking.getId(),
                booking.getResourceId(),
                booking.getStatus().name(),
                LocalDateTime.now()
        );

        try {

            producer.publish(event);

            log.info(
                    "Evento Kafka solicitado: {} | Reserva: {}",
                    eventType,
                    booking.getId()
            );

        } catch (RuntimeException exception) {

            log.error(
                    "No se pudo solicitar publicacion Kafka para reserva {}",
                    booking.getId(),
                    exception
            );
        }
    }

    // ============================================
    // 9. PUBLICAR EVENTOS DE OCUPACION EN KAFKA
    // ============================================

    private void publishOccupancyEvent(
            Booking booking,
            String eventType) {

        OccupancyKafkaProducer producer =
                occupancyProducerProvider.getIfAvailable();

        if (producer == null) {

            log.debug(
                    "Kafka de ocupacion desactivado para reserva {}",
                    booking.getId()
            );

            return;
        }

        OccupancyKafkaEvent event = new OccupancyKafkaEvent(
                UUID.randomUUID().toString(),
                eventType,
                booking.getId(),
                booking.getResourceId(),
                booking.getStatus().name(),
                LocalDateTime.now()
        );

        try {

            producer.publish(event);

            log.info(
                    "Evento de ocupacion solicitado: {} | Recurso: {} | Reserva: {}",
                    eventType,
                    booking.getResourceId(),
                    booking.getId()
            );

        } catch (RuntimeException exception) {

            log.error(
                    "Error al solicitar evento de ocupacion para reserva {}",
                    booking.getId(),
                    exception
            );
        }
    }

    // ============================================
    // 10. VALIDAR TRANSICIONES DE ESTADO
    // ============================================

    private void validateStatusTransition(
            BookingStatus currentStatus,
            BookingStatus newStatus) {

        if (currentStatus == null || newStatus == null) {

            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "Debe informar estados validos"
            );
        }

        boolean allowed = switch (currentStatus) {

            case SOLICITADA ->
                    newStatus == BookingStatus.APROBADA ||
                            newStatus == BookingStatus.CANCELADA;

            case APROBADA ->
                    newStatus == BookingStatus.EN_PREPARACION ||
                            newStatus == BookingStatus.CANCELADA;

            case EN_PREPARACION ->
                    newStatus == BookingStatus.EN_USO ||
                            newStatus == BookingStatus.CANCELADA;

            case EN_USO ->
                    newStatus == BookingStatus.DEVUELTA;

            case DEVUELTA, CANCELADA -> false;
        };

        if (!allowed) {

            throw new ResponseStatusException(
                    HttpStatus.CONFLICT,
                    "Transicion de estado no permitida: "
                            + currentStatus.name()
                            + " -> "
                            + newStatus.name()
            );
        }
    }
}
