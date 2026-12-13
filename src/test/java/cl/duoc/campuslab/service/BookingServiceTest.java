
package cl.duoc.campuslab.service;

import cl.duoc.campuslab.messaging.kafka.BookingKafkaEvent;
import cl.duoc.campuslab.messaging.kafka.BookingKafkaProducer;
import cl.duoc.campuslab.messaging.kafka.OccupancyKafkaEvent;
import cl.duoc.campuslab.messaging.kafka.OccupancyKafkaProducer;
import cl.duoc.campuslab.messaging.producer.BookingMessageProducer;
import cl.duoc.campuslab.model.Booking;
import cl.duoc.campuslab.model.BookingStatus;
import cl.duoc.campuslab.repository.BookingRepository;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class BookingServiceTest {

    @Mock
    private BookingRepository bookingRepository;

    @Mock
    private BookingMessageProducer bookingMessageProducer;

    @Mock
    private ObjectProvider<BookingKafkaProducer> kafkaProducerProvider;

    @Mock
    private ObjectProvider<OccupancyKafkaProducer> occupancyProducerProvider;

    @Mock
    private BookingKafkaProducer kafkaProducer;

    @Mock
    private OccupancyKafkaProducer occupancyProducer;

    @Mock
    private CatalogClient catalogClient;

    private BookingService bookingService;

    private Booking booking;

    @BeforeEach
    void setUp() {

        bookingService = new BookingService(
                bookingRepository,
                bookingMessageProducer,
                kafkaProducerProvider,
                occupancyProducerProvider,
                catalogClient
        );

        booking = new Booking();
        booking.setId(1L);
        booking.setUserEmail("test@campuslab.cl");
        booking.setResourceId("RECURSO-EP6-001");
        booking.setQuantity(1);
        booking.setStatus(BookingStatus.SOLICITADA);
    }

    @Test
    void createBookingShouldPreserveResourceIdAndPublishKafkaEvent() {

        when(bookingRepository.save(any(Booking.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));

        when(kafkaProducerProvider.getIfAvailable())
                .thenReturn(kafkaProducer);

        Booking result = bookingService.createBooking(booking);

        assertEquals("RECURSO-EP6-001", result.getResourceId());
        assertEquals(BookingStatus.SOLICITADA, result.getStatus());
        assertNotNull(result.getBookingDate());
        assertEquals(1, result.getQuantity());

        ArgumentCaptor<BookingKafkaEvent> captor =
                ArgumentCaptor.forClass(BookingKafkaEvent.class);

        verify(kafkaProducer).publish(captor.capture());

        BookingKafkaEvent event = captor.getValue();

        assertEquals(1L, event.bookingId());
        assertEquals("RECURSO-EP6-001", event.resourceId());
        assertEquals("BOOKING_CREATED", event.eventType());
        assertEquals("SOLICITADA", event.status());

        verifyNoInteractions(catalogClient);
        verifyNoInteractions(occupancyProducer);
    }

    @Test
    void createBookingShouldWorkWhenKafkaIsDisabled() {

        when(bookingRepository.save(any(Booking.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));

        Booking result = bookingService.createBooking(booking);

        assertNotNull(result);
        assertEquals("RECURSO-EP6-001", result.getResourceId());

        verify(kafkaProducer, never())
                .publish(any(BookingKafkaEvent.class));

        verifyNoInteractions(catalogClient);
        verifyNoInteractions(occupancyProducer);
    }

    @Test
    void updateStatusShouldPreserveResourceIdAndPublishKafkaEvent() {

        booking.setResourceId("1");
        booking.setQuantity(2);

        when(bookingRepository.findById(1L))
                .thenReturn(Optional.of(booking));

        when(bookingRepository.save(any(Booking.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));

        when(kafkaProducerProvider.getIfAvailable())
                .thenReturn(kafkaProducer);

        Booking result = bookingService.updateStatus(
                1L,
                BookingStatus.APROBADA
        );

        assertEquals(BookingStatus.APROBADA, result.getStatus());
        assertEquals("1", result.getResourceId());

        verify(catalogClient).reservarStock(
                1L, "1", 2
        );

        ArgumentCaptor<BookingKafkaEvent> captor =
                ArgumentCaptor.forClass(BookingKafkaEvent.class);

        verify(kafkaProducer).publish(captor.capture());

        assertEquals(
                "1",
                captor.getValue().resourceId()
        );

        assertEquals(
                "BOOKING_STATUS_CHANGED",
                captor.getValue().eventType()
        );

        verifyNoInteractions(occupancyProducer);
    }

    @Test
    void updateStatusToInUseShouldPublishOccupancyEvent() {

        booking.setStatus(BookingStatus.EN_PREPARACION);

        when(bookingRepository.findById(1L))
                .thenReturn(Optional.of(booking));

        when(bookingRepository.save(any(Booking.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));

        when(occupancyProducerProvider.getIfAvailable())
                .thenReturn(occupancyProducer);

        bookingService.updateStatus(1L, BookingStatus.EN_USO);

        ArgumentCaptor<OccupancyKafkaEvent> captor =
                ArgumentCaptor.forClass(OccupancyKafkaEvent.class);

        verify(occupancyProducer).publish(captor.capture());

        OccupancyKafkaEvent event = captor.getValue();

        assertEquals(1L, event.bookingId());
        assertEquals("RECURSO-EP6-001", event.resourceId());
        assertEquals("OCCUPANCY_STARTED", event.eventType());
        assertEquals("EN_USO", event.status());

        verifyNoInteractions(catalogClient);
        verifyNoInteractions(kafkaProducer);
    }

    @Test
    void updateStatusShouldRejectInvalidTransition() {

        when(bookingRepository.findById(1L))
                .thenReturn(Optional.of(booking));

        assertThrows(
                ResponseStatusException.class,
                () -> bookingService.updateStatus(
                        1L,
                        BookingStatus.DEVUELTA
                )
        );

        verify(bookingRepository, never())
                .save(any(Booking.class));

        verifyNoInteractions(catalogClient);
        verifyNoInteractions(kafkaProducer);
        verifyNoInteractions(occupancyProducer);
    }

    @Test
    void getBookingByIdShouldReturnBooking() {

        when(bookingRepository.findById(1L))
                .thenReturn(Optional.of(booking));

        Booking result = bookingService.getBookingById(1L);

        assertEquals(1L, result.getId());
        assertEquals("RECURSO-EP6-001", result.getResourceId());
    }

    @Test
    void getBookingByIdShouldReturnNotFoundWhenMissing() {

        when(bookingRepository.findById(99L))
                .thenReturn(Optional.empty());

        assertThrows(
                ResponseStatusException.class,
                () -> bookingService.getBookingById(99L)
        );
    }

    // ============================================
    // PRUEBAS DE INTEGRACION LOGICA CON CATALOGO
    // ============================================

    @Test
    void approvalShouldReserveStockBeforeSaving() {

        booking.setResourceId("1");
        booking.setQuantity(3);

        when(bookingRepository.findById(1L))
                .thenReturn(Optional.of(booking));

        when(bookingRepository.save(any(Booking.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));

        bookingService.updateStatus(1L, BookingStatus.APROBADA);

        var order = inOrder(catalogClient, bookingRepository);

        order.verify(catalogClient).reservarStock(1L, "1", 3);
        order.verify(bookingRepository).save(any(Booking.class));

        assertEquals(BookingStatus.APROBADA, booking.getStatus());
    }

    @Test
    void approvalShouldFailWhenCatalogRejectsStock() {

        booking.setResourceId("1");

        when(bookingRepository.findById(1L))
                .thenReturn(Optional.of(booking));

        doThrow(new ResponseStatusException(
                HttpStatus.CONFLICT,
                "Stock insuficiente"
        )).when(catalogClient).reservarStock(1L, "1", 1);

        assertThrows(
                ResponseStatusException.class,
                () -> bookingService.updateStatus(
                        1L,
                        BookingStatus.APROBADA
                )
        );

        assertEquals(BookingStatus.SOLICITADA, booking.getStatus());

        verify(bookingRepository, never())
                .save(any(Booking.class));

        verifyNoInteractions(kafkaProducer);
        verifyNoInteractions(occupancyProducer);
        verifyNoInteractions(bookingMessageProducer);
    }

    @Test
    void cancellationOfApprovedBookingShouldReleaseStock() {

        booking.setResourceId("1");
        booking.setStatus(BookingStatus.APROBADA);

        when(bookingRepository.findById(1L))
                .thenReturn(Optional.of(booking));

        when(bookingRepository.save(any(Booking.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));

        Booking result = bookingService.updateStatus(
                1L,
                BookingStatus.CANCELADA
        );

        assertEquals(BookingStatus.CANCELADA, result.getStatus());

        verify(catalogClient).liberarStock(1L, "1");
        verify(catalogClient, never())
                .reservarStock(any(), any(), any());
    }

    @Test
    void cancellationOfRequestedBookingShouldNotReleaseStock() {

        when(bookingRepository.findById(1L))
                .thenReturn(Optional.of(booking));

        when(bookingRepository.save(any(Booking.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));

        Booking result = bookingService.updateStatus(
                1L,
                BookingStatus.CANCELADA
        );

        assertEquals(BookingStatus.CANCELADA, result.getStatus());

        verifyNoInteractions(catalogClient);
    }

    @Test
    void cancellationShouldPropagateCatalogReleaseFailure() {
        booking.setResourceId("1");
        booking.setStatus(BookingStatus.APROBADA);

        when(bookingRepository.findById(1L))
                .thenReturn(Optional.of(booking));

        when(bookingRepository.save(any(Booking.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));

        doThrow(new ResponseStatusException(
                HttpStatus.SERVICE_UNAVAILABLE,
                "Catalog no disponible"
        )).when(catalogClient).liberarStock(1L, "1");

        assertThrows(
                ResponseStatusException.class,
                () -> bookingService.updateStatus(
                        1L, BookingStatus.CANCELADA)
        );

        verify(bookingRepository).save(any(Booking.class));
        verify(catalogClient).liberarStock(1L, "1");

        verifyNoInteractions(bookingMessageProducer);
        verifyNoInteractions(kafkaProducer);
        verifyNoInteractions(occupancyProducer);
    }
}
