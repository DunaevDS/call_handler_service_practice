package ru.example.cdr.web;

import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.method.ParameterErrors;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.context.request.WebRequest;
import org.springframework.web.method.annotation.HandlerMethodValidationException;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

import java.util.List;

/** Преобразует ошибки REST-запросов в структурированные HTTP-ответы. */
@RestControllerAdvice
public class ApiExceptionHandler extends ResponseEntityExceptionHandler {

    /** Формирует HTTP-ответ 404 с описанием отсутствующего ресурса. */
    @ExceptionHandler(ResourceNotFoundException.class)
    ProblemDetail handleNotFound(ResourceNotFoundException exception) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, exception.getMessage());
    }

    /** Формирует HTTP-ответ 400 с сообщением о недопустимом аргументе. */
    @ExceptionHandler(IllegalArgumentException.class)
    ProblemDetail handleInvalidArgument(IllegalArgumentException exception) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, exception.getMessage());
    }

    /** Формирует ответ со списком ошибок валидации полей запроса. */
    @Override
    protected ResponseEntity<Object> handleMethodArgumentNotValid(MethodArgumentNotValidException exception,
            HttpHeaders headers, HttpStatusCode status, WebRequest request) {
        List<FieldIssue> issues = exception.getBindingResult().getFieldErrors().stream()
                .map(error -> new FieldIssue(error.getField(), error.getDefaultMessage())).toList();
        return validationResponse(exception, headers, status, request, issues);
    }

    /** Формирует ответ с ошибками валидации параметров запроса; обработку ошибок возвращаемых значений передаёт Spring. */
    @Override
    protected ResponseEntity<Object> handleHandlerMethodValidationException(HandlerMethodValidationException exception,
            HttpHeaders headers, HttpStatusCode status, WebRequest request) {
        if (exception.isForReturnValue()) {
            return super.handleHandlerMethodValidationException(exception, headers, status, request);
        }
        List<FieldIssue> issues = exception.getParameterValidationResults().stream()
                .flatMap(result -> result instanceof ParameterErrors errors
                        ? errors.getFieldErrors().stream().map(error -> new FieldIssue(error.getField(), error.getDefaultMessage()))
                        : result.getResolvableErrors().stream().map(error ->
                                new FieldIssue(result.getMethodParameter().getParameterName(), error.getDefaultMessage())))
                .toList();
        return validationResponse(exception, headers, status, request, issues);
    }

    /** Формирует ответ для отсутствующего или некорректного тела JSON. */
    @Override
    protected ResponseEntity<Object> handleHttpMessageNotReadable(HttpMessageNotReadableException exception,
            HttpHeaders headers, HttpStatusCode status, WebRequest request) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, "Некорректное или отсутствующее тело JSON");
        return handleExceptionInternal(exception, problem, headers, status, request);
    }

    private ResponseEntity<Object> validationResponse(Exception exception, HttpHeaders headers, HttpStatusCode status,
            WebRequest request, List<FieldIssue> issues) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, "Ошибка валидации запроса");
        problem.setProperty("errors", issues);
        return handleExceptionInternal(exception, problem, headers, status, request);
    }

    /** Представляет ошибку валидации поля или параметра запроса. */
    public record FieldIssue(String field, String message) {
    }
}
