package org.refactorizando.domain.dto;

import java.util.Date;

public class AppOrder {

    private Integer id;
    private Date date;
    private String item;

    public AppOrder(Integer id, Date date, String item) {
        this.id = id;
        this.date = date;
        this.item = item;
    }

    public Integer getId() {
        return id;
    }

    public void setId(Integer id) {
        this.id = id;
    }

    public Date getDate() {
        return date;
    }

    public void setDate(Date date) {
        this.date = date;
    }

    public String getItem() {
        return item;
    }

    public void setItem(String item) {
        this.item = item;
    }



}
